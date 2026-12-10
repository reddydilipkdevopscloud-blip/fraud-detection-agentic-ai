"""Integration tests: U6 retraining trigger - end-to-end records.

Runs against real PostgreSQL (conftest ``db_engine``: migrations to
head, embedded/local instance) with injected training/registration
callables - no MLflow, no Databricks, no actual model registration:
``register_fn`` only RETURNS a payload. Records persist to the
append-only ``audit_events`` table exactly as production wiring would
(entity_type='retraining'); no other platform table is touched.
"""
from __future__ import annotations

import uuid

import pytest
from sqlalchemy import delete, select
from sqlalchemy.orm import Session

from fraud_platform.mlops import retraining as rt
from fraud_platform.models.entities import AuditEvent

pytestmark = pytest.mark.integration

GOOD_SUMMARY = {
    "dataset_version": "gold-2026-12-10",
    "row_count": 5000,
    "fraud_rows": 50,
    "null_rate": 0.0,
    "gold_health": "PASS",
}
PASSING_METRICS = {"precision": 0.90, "recall": 0.85, "f1": 0.87,
                   "pr_auc": 0.92, "roc_auc": 0.97}


@pytest.fixture()
def retraining_cleanup(db_engine):
    """Isolated: remove only THIS test file's audit rows (entity_type
    'retraining'), never other entities' records."""
    with db_engine.begin() as connection:
        connection.execute(
            delete(AuditEvent).where(AuditEvent.entity_type == "retraining")
        )
    yield


@pytest.fixture()
def audit_writer(db_engine):
    """Production-shaped sink: append-only audit_events row per run."""

    def write(record: rt.RetrainingRecord) -> None:
        with Session(db_engine) as session:
            session.add(
                AuditEvent(
                    entity_type="retraining",
                    entity_id=uuid.UUID(record.run_id),
                    action=record.status,
                    actor=f"retraining-trigger:{record.trigger}",
                    details={"record": record.to_dict()},
                )
            )
            session.commit()

    return write


def fetch_events(db_engine, run_id):
    with Session(db_engine) as session:
        return session.execute(
            select(AuditEvent).where(AuditEvent.entity_id
                                     == uuid.UUID(run_id))
        ).scalars().all()


def make_trigger(tmp_path, mode, sink):
    return rt.RetrainingTrigger(
        mode, lock_path=str(tmp_path / "retraining.lock"),
        record_sink=sink,
    )


class TestRetrainingRecords:
    def test_scheduled_trigger_completed_records_audit_event(
        self, db_engine, retraining_cleanup, audit_writer, tmp_path
    ):
        record = make_trigger(tmp_path, rt.TRIGGER_SCHEDULED,
                              audit_writer).execute(
            GOOD_SUMMARY,
            train_fn=lambda: dict(PASSING_METRICS),
            register_fn=lambda *a: {"model_version": 3,
                                    "mlflow_run_id": "ml-1"},
        )
        assert record.status == rt.STATUS_COMPLETED
        rows = fetch_events(db_engine, record.run_id)
        assert len(rows) == 1
        assert rows[0].action == "completed"
        assert rows[0].actor == "retraining-trigger:scheduled"
        assert rows[0].details["record"]["model_version"] == 3

    def test_manual_gate_failure_blocks_registration(
        self, db_engine, retraining_cleanup, audit_writer, tmp_path
    ):
        registered = []

        record = make_trigger(tmp_path, rt.TRIGGER_MANUAL,
                              audit_writer).execute(
            GOOD_SUMMARY,
            train_fn=lambda: dict(PASSING_METRICS, recall=0.10),
            register_fn=lambda *a: registered.append(1),
        )
        assert record.status == rt.STATUS_GATES_FAILED
        assert not registered
        rows = fetch_events(db_engine, record.run_id)
        assert len(rows) == 1
        assert rows[0].action == "gates_failed"
        assert rows[0].details["record"]["model_version"] is None
        failed = [g for g in rows[0].details["record"]["gates"]
                  if not g["passed"]]
        assert [g["gate"] for g in failed] == ["recall_min"]
        assert failed[0]["threshold"] == rt.load_gates()["recall_min"]

    def test_data_quality_declined_recorded(
        self, db_engine, retraining_cleanup, audit_writer, tmp_path
    ):
        record = make_trigger(tmp_path, rt.TRIGGER_DATA_QUALITY,
                              audit_writer).execute(
            dict(GOOD_SUMMARY, gold_health="FAIL"),
            train_fn=lambda: (_ for _ in ()).throw(
                AssertionError("must not train")),
            register_fn=lambda *a: (_ for _ in ()).throw(
                AssertionError("must not register")),
        )
        assert record.status == rt.STATUS_DECLINED
        rows = fetch_events(db_engine, record.run_id)
        assert len(rows) == 1 and rows[0].action == "declined_data_quality"

    def test_dataset_validation_rejection_recorded(
        self, db_engine, retraining_cleanup, audit_writer, tmp_path
    ):
        record = make_trigger(tmp_path, rt.TRIGGER_MANUAL,
                              audit_writer).execute(
            dict(GOOD_SUMMARY, row_count=5),
            train_fn=lambda: (_ for _ in ()).throw(
                AssertionError("must not train")),
            register_fn=lambda *a: (_ for _ in ()).throw(
                AssertionError("must not register")),
        )
        assert record.status == rt.STATUS_REJECTED
        assert "row_count" in record.reason
        rows = fetch_events(db_engine, record.run_id)
        assert rows[0].action == "rejected_validation"
        assert rows[0].details["record"]["reason"].startswith("row_count")

    def test_lock_contention_recorded(
        self, db_engine, retraining_cleanup, audit_writer, tmp_path
    ):
        holder = rt.SingleFlightLock(
            tmp_path / "retraining.lock", ttl_seconds=600
        ).acquire()
        try:
            record = make_trigger(tmp_path, rt.TRIGGER_SCHEDULED,
                                  audit_writer).execute(
                GOOD_SUMMARY,
                train_fn=lambda: (_ for _ in ()).throw(
                    AssertionError("must not train")),
                register_fn=lambda *a: (_ for _ in ()).throw(
                    AssertionError("must not register")),
            )
        finally:
            rt.SingleFlightLock(
                tmp_path / "retraining.lock"
            ).release(holder.owner)
        assert record.status == rt.STATUS_LOCKED
        assert record.lock_owner == holder.owner
        rows = fetch_events(db_engine, record.run_id)
        assert rows[0].action == "lock_contention"

    def test_full_metadata_recorded(
        self, db_engine, retraining_cleanup, audit_writer, tmp_path
    ):
        record = make_trigger(tmp_path, rt.TRIGGER_SCHEDULED,
                              audit_writer).execute(
            GOOD_SUMMARY,
            train_fn=lambda: dict(PASSING_METRICS),
            register_fn=lambda *a: {"model_version": 11,
                                    "mlflow_run_id": "ml-42"},
        )
        rows = fetch_events(db_engine, record.run_id)
        details = rows[0].details["record"]
        assert details["run_id"] == record.run_id
        uuid.UUID(details["run_id"])
        assert details["trigger"] == "scheduled"
        assert details["started_at"] and details["finished_at"]
        assert details["dataset_version"] == GOOD_SUMMARY["dataset_version"]
        assert details["metrics"] == PASSING_METRICS
        assert len(details["gates"]) == 5
        assert details["model_version"] == 11
        assert details["mlflow_run_id"] == "ml-42"
        assert details["lock_owner"]
        assert details["status"] == "completed"

    def test_training_failure_recorded_and_lock_released(
        self, db_engine, retraining_cleanup, audit_writer, tmp_path
    ):
        lock_path = tmp_path / "retraining.lock"

        def boom():
            raise RuntimeError("grid exploded")

        record = make_trigger(tmp_path, rt.TRIGGER_SCHEDULED,
                              audit_writer).execute(
            GOOD_SUMMARY, train_fn=boom,
            register_fn=lambda *a: (_ for _ in ()).throw(
                AssertionError("must not register")),
        )
        assert record.status == rt.STATUS_TRAINING_FAILED
        assert record.error_class == "RuntimeError"
        assert not lock_path.exists()
        rows = fetch_events(db_engine, record.run_id)
        assert rows[0].action == "training_failed"
