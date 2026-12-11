"""Unit tests: U6 retraining trigger (fraud_platform.mlops.retraining).

Repository-level only - no database, no Databricks, no MLflow: training
and registration are injected callables (spies record every call).

The authoritative GATES source
(deploy/databricks/pipeline2/training_gates.py) is parsed for real in
TestGatesSource and its values pinned to the documented thresholds;
malformed-source cases use synthetic files in tmp_path. No test
hardcodes threshold expectations beyond pinning the authoritative
values and proving boundary behavior against them.
"""
from __future__ import annotations

import uuid

import pytest

from fraud_platform.mlops import retraining as rt

GOOD_SUMMARY = {
    "dataset_version": "gold-2026-12-10",
    "row_count": 5000,
    "fraud_rows": 50,
    "null_rate": 0.0,
    "gold_health": "PASS",
}
PASSING_METRICS = {"precision": 0.90, "recall": 0.85, "f1": 0.87,
                   "pr_auc": 0.92, "roc_auc": 0.97}


def make_trigger(tmp_path, mode=rt.TRIGGER_DATA_QUALITY, *, sink=None,
                 gates_path=None, ttl=3600.0):
    return rt.RetrainingTrigger(
        mode, gates_path=gates_path,
        lock_path=str(tmp_path / "retraining.lock"),
        lock_ttl_seconds=ttl, record_sink=sink,
    )


class TestGatesSource:
    def test_authoritative_gates_match_documented_thresholds(self):
        # The ONLY place the five thresholds are pinned: parsed from the
        # real notebook source, compared to the documented table.
        gates = rt.load_gates()
        assert gates == {"precision_min": 0.60, "recall_min": 0.60,
                         "f1_min": 0.60, "pr_auc_min": 0.70,
                         "roc_auc_min": 0.80}
        # The module itself must not carry a duplicated copy of the
        # numbers - only the parsed source may provide them.
        import inspect

        src = inspect.getsource(rt)
        for literal in ("0.60", "0.6,", "0.70", "0.7,", "0.80"):
            assert literal not in src, literal

    def test_missing_gates_file_fails_closed(self, tmp_path):
        with pytest.raises(rt.GatesUnavailableError, match="not readable"):
            rt.load_gates(str(tmp_path / "absent.py"))

    def test_gates_literal_missing_or_unparseable_fails_closed(self,
                                                               tmp_path):
        no_gates = tmp_path / "no_gates.py"
        no_gates.write_text("x = 1\n", encoding="utf-8")
        with pytest.raises(rt.GatesUnavailableError,
                           match="no GATES assignment"):
            rt.load_gates(str(no_gates))
        bad = tmp_path / "bad_gates.py"
        bad.write_text("GATES = {precision_min: 0.6}\n", encoding="utf-8")
        with pytest.raises(rt.GatesUnavailableError, match="not a valid"):
            rt.load_gates(str(bad))
        incomplete = tmp_path / "incomplete.py"
        incomplete.write_text(
            "GATES = {\"precision_min\": 0.6, \"recall_min\": 0.6}\n",
            encoding="utf-8",
        )
        with pytest.raises(rt.GatesUnavailableError, match="missing"):
            rt.load_gates(str(incomplete))


class TestGateEvaluation:
    @pytest.mark.parametrize("gate_key,metric", [
        ("precision_min", "precision"),
        ("recall_min", "recall"),
        ("f1_min", "f1"),
        ("pr_auc_min", "pr_auc"),
        ("roc_auc_min", "roc_auc"),
    ])
    def test_each_threshold_boundary(self, gate_key, metric):
        gates = rt.load_gates()  # authoritative values
        threshold = gates[gate_key]
        below = dict(PASSING_METRICS)
        below[metric] = threshold - 0.001
        results, passed = rt.evaluate_gates(below, gates)
        this = next(r for r in results if r.gate == gate_key)
        assert this.passed is False and this.value == pytest.approx(
            threshold - 0.001)
        assert passed is False  # one failed gate fails the run
        exact = dict(PASSING_METRICS)
        exact[metric] = threshold
        results, passed = rt.evaluate_gates(exact, gates)
        assert all(r.passed for r in results) and passed is True


class TestTriggers:
    def test_scheduled_trigger_proceeds_and_completes(self, tmp_path):
        registered = []

        def register_fn(record, metrics):
            registered.append(metrics)
            return {"model_version": 3, "mlflow_run_id": "run-1"}

        record = make_trigger(tmp_path, rt.TRIGGER_SCHEDULED).execute(
            GOOD_SUMMARY, train_fn=lambda: dict(PASSING_METRICS),
            register_fn=register_fn,
        )
        assert record.trigger == rt.TRIGGER_SCHEDULED
        assert record.status == rt.STATUS_COMPLETED
        assert record.model_version == 3
        assert registered, "registration must run when all gates pass"

    def test_manual_trigger_proceeds_but_stays_gated(self, tmp_path):
        registered = []

        def register_fn(record, metrics):
            registered.append(metrics)
            return {"model_version": 4, "mlflow_run_id": "run-2"}

        record = make_trigger(tmp_path, rt.TRIGGER_MANUAL).execute(
            GOOD_SUMMARY, train_fn=lambda: dict(PASSING_METRICS),
            register_fn=register_fn,
        )
        assert record.trigger == rt.TRIGGER_MANUAL
        assert record.status == rt.STATUS_COMPLETED
        assert registered

    def test_data_quality_mode_declines_without_gold_health(self,
                                                            tmp_path):
        trained = []

        record = make_trigger(
            tmp_path, rt.TRIGGER_DATA_QUALITY
        ).execute(
            dict(GOOD_SUMMARY, gold_health="FAIL"),
            train_fn=lambda: trained.append(1) or dict(PASSING_METRICS),
            register_fn=lambda *a: pytest.fail("must not register"),
        )
        assert record.status == rt.STATUS_DECLINED
        assert "gold_health" in record.reason
        assert not trained, "a declined trigger must never train"

    def test_invalid_trigger_mode_rejected(self, tmp_path):
        with pytest.raises(rt.RetrainingError, match="unknown trigger"):
            make_trigger(tmp_path, "backdoor")


class TestDatasetValidation:
    def test_validation_rejects_insufficient_rows(self, tmp_path):
        record = make_trigger(tmp_path, rt.TRIGGER_SCHEDULED).execute(
            dict(GOOD_SUMMARY, row_count=10),
            train_fn=lambda: pytest.fail("must not train"),
            register_fn=lambda *a: pytest.fail("must not register"),
        )
        assert record.status == rt.STATUS_REJECTED
        assert "row_count" in record.reason

    def test_validation_fails_closed_on_malformed_summary(self, tmp_path):
        record = make_trigger(tmp_path, rt.TRIGGER_MANUAL).execute(
            ["not", "a", "mapping"],
            train_fn=lambda: pytest.fail("must not train"),
            register_fn=lambda *a: pytest.fail("must not register"),
        )
        assert record.status == rt.STATUS_REJECTED
        assert "not a mapping" in record.reason

    def test_manual_override_cannot_bypass_validation(self, tmp_path):
        trained = []
        record = make_trigger(tmp_path, rt.TRIGGER_MANUAL).execute(
            dict(GOOD_SUMMARY, row_count=50),
            train_fn=lambda: trained.append(1) or dict(PASSING_METRICS),
            register_fn=lambda *a: pytest.fail("must not register"),
        )
        assert record.status == rt.STATUS_REJECTED
        assert not trained

    def test_manual_override_cannot_bypass_gates(self, tmp_path):
        registered = []
        failing = dict(PASSING_METRICS, recall=0.10)
        record = make_trigger(tmp_path, rt.TRIGGER_MANUAL).execute(
            GOOD_SUMMARY, train_fn=lambda: failing,
            register_fn=lambda *a: registered.append(1),
        )
        assert record.status == rt.STATUS_GATES_FAILED
        assert "recall_min" in record.reason
        assert not registered, "manual runs must not register on failed gates"


class TestRegistration:
    def test_registration_blocked_when_any_gate_fails(self, tmp_path):
        registered = []
        failing = dict(PASSING_METRICS, pr_auc=0.55)
        record = make_trigger(tmp_path, rt.TRIGGER_SCHEDULED).execute(
            GOOD_SUMMARY, train_fn=lambda: failing,
            register_fn=lambda *a: registered.append(1) or {},
        )
        assert record.status == rt.STATUS_GATES_FAILED
        assert record.model_version is None
        assert not registered
        failed = [g for g in record.gates if not g["passed"]]
        assert [g["gate"] for g in failed] == ["pr_auc_min"]
        assert failed[0]["threshold"] == 0.70

    def test_registration_allowed_when_all_gates_pass(self, tmp_path):
        record = make_trigger(tmp_path, rt.TRIGGER_SCHEDULED).execute(
            GOOD_SUMMARY, train_fn=lambda: dict(PASSING_METRICS),
            register_fn=lambda *a: {"model_version": 7,
                                   "mlflow_run_id": "run-3"},
        )
        assert record.status == rt.STATUS_COMPLETED
        assert record.model_version == 7
        assert record.mlflow_run_id == "run-3"
        assert all(g["passed"] for g in record.gates)


class TestMetadataRecording:
    def test_record_metadata_roundtrip(self, tmp_path):
        records = []
        record = make_trigger(tmp_path, rt.TRIGGER_SCHEDULED,
                              sink=records.append).execute(
            GOOD_SUMMARY, train_fn=lambda: dict(PASSING_METRICS),
            register_fn=lambda *a: {"model_version": 2,
                                   "mlflow_run_id": "m-1"},
        )
        # exactly one full record, via the sink AND the return value
        assert len(records) == 1
        assert records[0] is record
        # run id is a real UUID (audit entity id)
        uuid.UUID(record.run_id)
        assert record.started_at and record.finished_at
        assert record.started_at <= record.finished_at
        assert record.dataset_version == GOOD_SUMMARY["dataset_version"]
        assert record.metrics == pytest.approx(PASSING_METRICS)
        assert len(record.gates) == 5
        assert record.lock_owner
        # to_dict() is JSON-serializable (audit details column)
        assert set(record.to_dict()) >= {
            "run_id", "trigger", "status", "reason", "started_at",
            "finished_at", "metrics", "gates", "model_version",
            "mlflow_run_id", "dataset_version",
        }


class TestLock:
    def test_lock_acquisition_success(self, tmp_path):
        lock = rt.SingleFlightLock(tmp_path / "r.lock", ttl_seconds=60)
        acquired = lock.acquire()
        assert acquired.owner
        assert acquired.taken_over_from is None
        assert lock._read()["owner"] == acquired.owner

    def test_concurrent_execution_rejected(self, tmp_path):
        # SAME lock file as make_trigger uses - real contention
        holder = rt.SingleFlightLock(
            tmp_path / "retraining.lock", ttl_seconds=600
        ).acquire()
        trained = []
        record = make_trigger(tmp_path, rt.TRIGGER_SCHEDULED).execute(
            GOOD_SUMMARY,
            train_fn=lambda: trained.append(1) or dict(PASSING_METRICS),
            register_fn=lambda *a: pytest.fail("must not register"),
        )
        assert record.status == rt.STATUS_LOCKED
        assert record.lock_owner == holder.owner
        assert not trained
        rt.SingleFlightLock(
            tmp_path / "retraining.lock"
        ).release(holder.owner)  # clean up

    def test_ttl_expiration_allows_stale_takeover(self, tmp_path):
        lock = rt.SingleFlightLock(tmp_path / "r.lock", ttl_seconds=0.01)
        first = lock.acquire()
        import time as _time
        _time.sleep(0.05)  # lock is now stale
        acquired = lock.acquire()
        assert acquired.taken_over_from == first.owner

    def test_malformed_lock_refuses_to_steal(self, tmp_path):
        path = tmp_path / "r.lock"
        path.write_text("not json", encoding="utf-8")
        lock = rt.SingleFlightLock(path, ttl_seconds=0.0)
        with pytest.raises(rt.LockBusyError, match="malformed"):
            lock.acquire()
        assert path.exists()  # untouched for operator inspection

    def test_safe_release_after_success(self, tmp_path):
        lock_path = tmp_path / "r.lock"
        record = make_trigger(
            tmp_path, rt.TRIGGER_SCHEDULED
        ).execute(
            GOOD_SUMMARY, train_fn=lambda: dict(PASSING_METRICS),
            register_fn=lambda *a: {"model_version": 1},
        )
        assert record.status == rt.STATUS_COMPLETED
        assert record.lock_release_error is None
        assert not lock_path.exists()

    def test_safe_release_after_failure(self, tmp_path):
        lock_path = tmp_path / "r.lock"

        def boom():
            raise RuntimeError("training exploded")

        record = make_trigger(
            tmp_path, rt.TRIGGER_SCHEDULED
        ).execute(
            GOOD_SUMMARY, train_fn=boom,
            register_fn=lambda *a: pytest.fail("must not register"),
        )
        assert record.status == rt.STATUS_TRAINING_FAILED
        assert not lock_path.exists(), "failed runs still release the lock"

    def test_lock_ownership_protection(self, tmp_path):
        lock = rt.SingleFlightLock(tmp_path / "r.lock", ttl_seconds=60)
        acquired = lock.acquire()
        with pytest.raises(rt.LockReleaseError, match="refusing to release"):
            lock.release("some-other-run")
        # the other run's lock survives the wrong-owner release attempt
        assert lock._read()["owner"] == acquired.owner
        lock.release(acquired.owner)
        assert not lock.path.exists()


class TestFailureReporting:
    def test_training_failure_reporting(self, tmp_path):
        def boom():
            raise ValueError("grid search crashed")

        record = make_trigger(tmp_path, rt.TRIGGER_SCHEDULED).execute(
            GOOD_SUMMARY, train_fn=boom,
            register_fn=lambda *a: pytest.fail("must not register"),
        )
        assert record.status == rt.STATUS_TRAINING_FAILED
        assert record.error_class == "ValueError"
        assert "training raised ValueError" in record.reason
        assert record.model_version is None

    def test_training_without_metrics_reports_failure(self, tmp_path):
        record = make_trigger(tmp_path, rt.TRIGGER_SCHEDULED).execute(
            GOOD_SUMMARY, train_fn=lambda: None,
            register_fn=lambda *a: pytest.fail("must not register"),
        )
        assert record.status == rt.STATUS_TRAINING_FAILED
        assert "no metric mapping" in record.reason

    def test_evaluation_failure_reporting(self, tmp_path):
        metrics = {"precision": 0.10, "recall": 0.10, "f1": 0.10,
                   "pr_auc": 0.10, "roc_auc": 0.10}
        record = make_trigger(tmp_path, rt.TRIGGER_SCHEDULED).execute(
            GOOD_SUMMARY, train_fn=lambda: metrics,
            register_fn=lambda *a: pytest.fail("must not register"),
        )
        assert record.status == rt.STATUS_GATES_FAILED
        assert "registration blocked" in record.reason
        failed = [g["gate"] for g in record.gates if not g["passed"]]
        assert set(failed) == set(rt.GATE_KEYS)

    def test_registration_failure_reporting(self, tmp_path):
        def bad_register(record, metrics):
            raise RuntimeError("UC rejected the version")

        record = make_trigger(tmp_path, rt.TRIGGER_SCHEDULED).execute(
            GOOD_SUMMARY, train_fn=lambda: dict(PASSING_METRICS),
            register_fn=bad_register,
        )
        assert record.status == rt.STATUS_REGISTRATION_FAILED
        assert record.error_class == "RuntimeError"
        assert "registration raised RuntimeError" in record.reason
        assert record.model_version is None

    def test_registration_without_model_version_reports_failure(self,
                                                                tmp_path):
        record = make_trigger(tmp_path, rt.TRIGGER_SCHEDULED).execute(
            GOOD_SUMMARY, train_fn=lambda: dict(PASSING_METRICS),
            register_fn=lambda *a: {"something": "else"},
        )
        assert record.status == rt.STATUS_REGISTRATION_FAILED
        assert "no model_version" in record.reason


class TestNoAutomaticPromotion:
    def test_no_promotion_api_exists(self):
        import inspect

        src = inspect.getsource(rt)
        for banned_call in ("set_registered_model_alias", "set_alias",
                            "promote_champion", "update_serving_endpoint"):
            assert banned_call not in src, banned_call
        for banned_attr in ("promote", "promote_model", "set_champion",
                            "update_endpoint"):
            assert not hasattr(rt, banned_attr), banned_attr
