"""U6 retraining trigger - mode-aware, gated, single-flight orchestration.

Status: AUTHORED, NOT DEPLOYED/NOT RUN (repository-level only). Fills the
MLOps-audit gap "no scheduled retraining trigger". The original U6 commits
(cc9a800/3db3637) were destroyed by environment wipes before ever being
pushed; this is a rebuild from the preserved design spec - see
U6-RECOVERY-INVENTORY.md at the repo root.

Non-negotiables, each pinned by tests/unit/test_retraining.py:

* The five quality thresholds live ONLY in
  ``deploy/databricks/pipeline2/training_gates.py`` (the ``GATES`` dict).
  This module PARSES that source and fails closed when it is missing,
  unparsable, or incomplete - thresholds are never redefined here.
* Dataset validation runs BEFORE training for EVERY trigger mode. A
  manual run can never bypass data validation, and no mode can bypass
  the model quality gates.
* No model registers when any gate fails: ``register_fn`` is not even
  called.
* Champion promotion does not exist in this module by design - alias
  promotion and endpoint updates remain MANUAL operator steps
  (training_gates runbook, docs/MODEL-LIFECYCLE.md).
* One retraining run at a time: a file-based single-flight lock with
  TTL and stale takeover. A run never releases another run's lock;
  the lock releases on success AND on failure, explicitly.
"""

from __future__ import annotations

import ast
import json
import logging
import os
import re
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, Optional

logger = logging.getLogger(__name__)

TRIGGER_SCHEDULED = "scheduled"
TRIGGER_DATA_QUALITY = "data-quality"
TRIGGER_MANUAL = "manual"
VALID_TRIGGERS = (TRIGGER_SCHEDULED, TRIGGER_DATA_QUALITY, TRIGGER_MANUAL)

# Authoritative gate keys -> the metric each gate evaluates.
GATE_KEYS = ("precision_min", "recall_min", "f1_min", "pr_auc_min",
             "roc_auc_min")
GATE_METRIC = {
    "precision_min": "precision",
    "recall_min": "recall",
    "f1_min": "f1",
    "pr_auc_min": "pr_auc",
    "roc_auc_min": "roc_auc",
}

# Repository checkout this file lives in:
# src/fraud_platform/mlops/retraining.py -> parents[3] = fraud-platform/
DEFAULT_GATES_PATH = (Path(__file__).resolve().parents[3] / "deploy"
                      / "databricks" / "pipeline2" / "training_gates.py")

STATUS_DECLINED = "declined_data_quality"
STATUS_LOCKED = "lock_contention"
STATUS_REJECTED = "rejected_validation"
STATUS_TRAINING_FAILED = "training_failed"
STATUS_GATES_FAILED = "gates_failed"
STATUS_REGISTRATION_FAILED = "registration_failed"
STATUS_COMPLETED = "completed"
STATUS_ERROR = "error"


class RetrainingError(RuntimeError):
    """Base class for retraining-trigger failures (never a silent skip)."""


class GatesUnavailableError(RetrainingError):
    """The authoritative GATES source is missing/unparsable - fail closed."""


class LockBusyError(RetrainingError):
    """The single-flight lock is held by a live run."""

    def __init__(self, reason: str, owner: Optional[str] = None,
                 age_seconds: Optional[float] = None):
        super().__init__(reason)
        self.existing_owner = owner
        self.age_seconds = age_seconds


class LockReleaseError(RetrainingError):
    """Lock release failed (ownership mismatch or OS error)."""


def _utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


@dataclass(frozen=True)
class GateResult:
    gate: str
    metric: str
    value: Optional[float]
    threshold: float
    passed: bool


@dataclass(frozen=True)
class TriggerDecision:
    proceed: bool
    reason: str


@dataclass
class AcquiredLock:
    owner: str
    taken_over_from: Optional[str] = None


@dataclass
class RetrainingRecord:
    """Full record of one trigger attempt - retained, never a secret.

    Contains only run metadata (ids, mode, timestamps, metrics, gate
    outcomes); no credentials, connection strings or secrets are ever
    placed on it.
    """

    run_id: str
    trigger: str
    status: str
    reason: str
    started_at: str
    finished_at: Optional[str] = None
    dataset_version: Optional[str] = None
    git_sha: Optional[str] = None
    metrics: Optional[dict] = None
    gates: Optional[list] = None
    model_version: Optional[Any] = None
    mlflow_run_id: Optional[str] = None
    error_class: Optional[str] = None
    lock_owner: Optional[str] = None
    lock_taken_over_from: Optional[str] = None
    lock_release_error: Optional[str] = None

    def to_dict(self) -> dict:
        return asdict(self)


def load_gates(path: Optional[str] = None) -> dict:
    """Parse the authoritative GATES dict from the training notebook.

    Fail closed: a missing file, a missing GATES literal, an unparsable
    literal, or an incomplete key set all raise GatesUnavailableError -
    the trigger then refuses to run at all (never trains ungated).
    """
    source = Path(path) if path else DEFAULT_GATES_PATH
    try:
        text = source.read_text(encoding="utf-8")
    except OSError as exc:
        raise GatesUnavailableError(
            f"authoritative gates source not readable: {source} "
            f"({exc.strerror or type(exc).__name__})"
        ) from exc
    match = re.search(r"GATES\s*=\s*(\{[^}]*\})", text, re.DOTALL)
    if not match:
        raise GatesUnavailableError(
            f"no GATES assignment found in {source}"
        )
    try:
        parsed = ast.literal_eval(match.group(1))
    except (ValueError, SyntaxError) as exc:
        raise GatesUnavailableError(
            f"GATES literal in {source} is not a valid dict literal: {exc}"
        ) from exc
    missing = [k for k in GATE_KEYS if k not in parsed]
    if missing:
        raise GatesUnavailableError(
            f"GATES in {source} is missing thresholds: {missing}"
        )
    gates: dict = {}
    for key in GATE_KEYS:
        value = parsed[key]
        if not _is_number(value):
            raise GatesUnavailableError(
                f"GATES[{key!r}] in {source} is not numeric: {value!r}"
            )
        gates[key] = float(value)
    return gates


def evaluate_gates(metrics: Mapping[str, Any],
                   gates: Mapping[str, float]) -> tuple:
    """Evaluate all five gates. Returns (results, all_passed)."""
    results = []
    for key in GATE_KEYS:
        metric = GATE_METRIC[key]
        value = metrics.get(metric) if isinstance(metrics, Mapping) else None
        threshold = gates[key]
        passed = _is_number(value) and float(value) >= threshold
        results.append(GateResult(
            gate=key, metric=metric,
            value=float(value) if _is_number(value) else None,
            threshold=threshold, passed=passed,
        ))
    return results, all(r.passed for r in results)


def validate_dataset(summary: Any, *, min_rows: int,
                     max_null_rate: float) -> tuple:
    """Fail-closed dataset validation - runs for EVERY trigger mode.

    Returns (passed, reason). A malformed summary (wrong types, missing
    fields) is a REJECTION, never a pass; an explicit gold health FAIL
    is a rejection regardless of mode.
    """
    if not isinstance(summary, Mapping):
        return False, "dataset summary is not a mapping"
    version = summary.get("dataset_version")
    if not isinstance(version, str) or not version.strip():
        return False, "dataset_version missing/empty"
    health = summary.get("gold_health")
    if health is not None and health != "PASS":
        return False, f"gold health reported {health!r}"
    row_count = summary.get("row_count")
    if not _is_number(row_count) or row_count < min_rows:
        return (False,
                f"row_count {row_count!r} below minimum {min_rows}")
    fraud_rows = summary.get("fraud_rows")
    if not _is_number(fraud_rows) or fraud_rows <= 0:
        return False, f"fraud_rows {fraud_rows!r} must be positive"
    null_rate = summary.get("null_rate")
    if not _is_number(null_rate) or null_rate < 0:
        return False, f"null_rate {null_rate!r} is not a non-negative number"
    if null_rate > max_null_rate:
        return False, f"null_rate {null_rate} above maximum {max_null_rate}"
    return True, "dataset validation passed"


class SingleFlightLock:
    """File-based TTL lock - one retraining run at a time.

    * Atomic first acquisition (O_CREAT | O_EXCL).
    * A lock older than the TTL is STALE and may be taken over; the
      takeover records whose lock was superseded.
    * A malformed lock (no timestamp) is NEVER silently stolen - the
      acquisition fails explicitly so an operator can inspect it.
    * release() is ownership-guarded: a run can never release another
      run's lock.
    """

    def __init__(self, path, ttl_seconds: float = 3600.0,
                 clock: Callable[[], float] = time.time):
        self.path = Path(path)
        self.ttl_seconds = ttl_seconds
        self.clock = clock

    def _read(self) -> Optional[dict]:
        try:
            return json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None

    def acquire(self) -> AcquiredLock:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        owner = uuid.uuid4().hex
        payload = json.dumps(
            {"owner": owner, "acquired_at": self.clock(),
             "pid": os.getpid()}
        )
        try:
            fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY,
                         0o600)
        except FileExistsError:
            existing = self._read()
            if not isinstance(existing, dict) or not isinstance(
                existing.get("acquired_at"), (int, float)
            ):
                raise LockBusyError(
                    f"lock {self.path} is malformed (no timestamp); "
                    "refusing to steal - inspect and remove manually"
                ) from None
            age = self.clock() - existing["acquired_at"]
            if age < self.ttl_seconds:
                raise LockBusyError(
                    f"retraining already running (lock age {age:.0f}s "
                    f"< ttl {self.ttl_seconds:.0f}s)",
                    owner=existing.get("owner"), age_seconds=age,
                ) from None
            # Stale: compare-and-swap style takeover.
            tmp = self.path.parent / f"{self.path.name}.{owner}.tmp"
            tmp.write_text(payload, encoding="utf-8")
            os.replace(tmp, self.path)
            confirmed = self._read()
            if confirmed and confirmed.get("owner") == owner:
                return AcquiredLock(owner=owner,
                                     taken_over_from=existing.get("owner"))
            raise LockBusyError(
                "stale lock was taken over concurrently by another run"
            ) from None
        os.write(fd, payload.encode("utf-8"))
        os.close(fd)
        return AcquiredLock(owner=owner)

    def release(self, owner: str) -> None:
        current = self._read()
        if not isinstance(current, dict):
            raise LockReleaseError(
                f"lock {self.path} unreadable at release; not removed"
            )
        if current.get("owner") != owner:
            raise LockReleaseError(
                f"lock {self.path} is owned by "
                f"{current.get('owner')!r}, not this run "
                f"({owner!r}); refusing to release"
            )
        try:
            self.path.unlink()
        except OSError as exc:
            raise LockReleaseError(
                f"cannot remove lock {self.path}: "
                f"{exc.strerror or type(exc).__name__}"
            ) from exc


class RetrainingTrigger:
    """Mode-aware retraining orchestrator (never a bypass).

    Modes:
    * scheduled - cadence is owned by the job schedule; the trigger
      still validates the dataset and gates every run.
    * data-quality (recommended default) - additionally declines
      unless the gold health check reports PASS.
    * manual - operator-initiated; identical validation and gates -
      a manual run can NEVER bypass them.
    """

    def __init__(self, mode: str = TRIGGER_DATA_QUALITY, *,
                 gates_path: Optional[str] = None,
                 lock_path: str = "/tmp/fraud-platform/retraining.lock",
                 lock_ttl_seconds: float = 3600.0,
                 min_training_rows: int = 1000,
                 max_null_rate: float = 0.05,
                 git_sha: Optional[str] = None,
                 record_sink: Optional[Callable[[RetrainingRecord],
                                                None]] = None,
                 clock: Callable[[], float] = time.time):
        if mode not in VALID_TRIGGERS:
            raise RetrainingError(
                f"unknown trigger mode {mode!r}; "
                f"expected one of {VALID_TRIGGERS}"
            )
        self.mode = mode
        self.gates = load_gates(gates_path)  # fail closed at construction
        self.lock_path = lock_path
        self.lock_ttl_seconds = lock_ttl_seconds
        self.min_training_rows = min_training_rows
        self.max_null_rate = max_null_rate
        self.git_sha = git_sha
        self.record_sink = record_sink
        self.clock = clock

    def decide(self, dataset_summary: Any) -> TriggerDecision:
        """Mode-level eligibility. Content validation always follows."""
        if self.mode == TRIGGER_DATA_QUALITY:
            health = None
            if isinstance(dataset_summary, Mapping):
                health = dataset_summary.get("gold_health")
            if health != "PASS":
                return TriggerDecision(
                    False,
                    f"data-quality trigger declined: gold_health={health!r}",
                )
        return TriggerDecision(
            True,
            f"trigger mode {self.mode} proceeding to dataset validation",
        )

    def execute(self, dataset_summary: Any, *, train_fn: Callable[[],
                                                                Mapping],
                register_fn: Callable[[RetrainingRecord,
                                       Mapping], Mapping]
                ) -> RetrainingRecord:
        """Run one gated retraining attempt, single-flight.

        train_fn returns the evaluation metrics mapping; register_fn is
        called ONLY when every gate passed and returns a mapping with
        at least ``model_version`` (e.g. plus ``mlflow_run_id``). Both
        are injected so this module never binds to MLflow/Databricks.
        """
        record = RetrainingRecord(
            run_id=str(uuid.uuid4()), trigger=self.mode,
            status=STATUS_ERROR, reason="not started",
            started_at=_utcnow_iso(), git_sha=self.git_sha,
        )
        lock = SingleFlightLock(self.lock_path, self.lock_ttl_seconds,
                                clock=self.clock)
        owner: Optional[str] = None
        try:
            decision = self.decide(dataset_summary)
            if not decision.proceed:
                record.status = STATUS_DECLINED
                record.reason = decision.reason
                return record
            try:
                acquired = lock.acquire()
            except LockBusyError as exc:
                record.status = STATUS_LOCKED
                record.reason = str(exc)
                record.lock_owner = exc.existing_owner
                return record
            owner = acquired.owner
            record.lock_owner = owner
            record.lock_taken_over_from = acquired.taken_over_from
            if isinstance(dataset_summary, Mapping):
                record.dataset_version = dataset_summary.get(
                    "dataset_version"
                )

            passed, reason = validate_dataset(
                dataset_summary, min_rows=self.min_training_rows,
                max_null_rate=self.max_null_rate,
            )
            if not passed:
                record.status = STATUS_REJECTED
                record.reason = reason
                return record

            try:
                metrics = train_fn()
            except Exception as exc:  # training failure - reported
                record.status = STATUS_TRAINING_FAILED
                record.reason = (f"training raised "
                                 f"{type(exc).__name__}")
                record.error_class = type(exc).__name__
                return record
            if not isinstance(metrics, Mapping):
                record.status = STATUS_TRAINING_FAILED
                record.reason = ("training produced no metric mapping "
                                 f"({type(metrics).__name__})")
                return record
            record.metrics = {
                str(k): float(v) for k, v in metrics.items()
                if _is_number(v)
            }

            results, all_passed = evaluate_gates(metrics, self.gates)
            record.gates = [asdict(r) for r in results]
            if not all_passed:
                failed = [f"{r.gate}={r.value} < {r.threshold}"
                          for r in results if not r.passed]
                record.status = STATUS_GATES_FAILED
                record.reason = ("registration blocked; failed gates: "
                                 + ", ".join(failed))
                return record

            try:
                registration = register_fn(record, metrics)
            except Exception as exc:  # registration failure - reported
                record.status = STATUS_REGISTRATION_FAILED
                record.reason = f"registration raised {type(exc).__name__}"
                record.error_class = type(exc).__name__
                return record
            if (not isinstance(registration, Mapping)
                    or "model_version" not in registration):
                record.status = STATUS_REGISTRATION_FAILED
                record.reason = ("registration returned no model_version; "
                                 "nothing registered")
                return record
            record.model_version = registration.get("model_version")
            record.mlflow_run_id = registration.get("mlflow_run_id")
            record.status = STATUS_COMPLETED
            record.reason = ("gates passed; model registered "
                             "(promotion stays a manual operator step)")
            return record
        except Exception as exc:  # defensive: never lose the run record
            record.status = STATUS_ERROR
            record.reason = f"unexpected {type(exc).__name__}"
            record.error_class = type(exc).__name__
            return record
        finally:
            if owner is not None:
                try:
                    lock.release(owner)
                except Exception as exc:
                    record.lock_release_error = (
                        f"{type(exc).__name__}: {exc}"
                    )
            record.finished_at = _utcnow_iso()
            if self.record_sink is not None:
                try:
                    self.record_sink(record)
                except Exception:  # sink must never mask the outcome
                    logger.exception("retraining record sink failed")
        return record
