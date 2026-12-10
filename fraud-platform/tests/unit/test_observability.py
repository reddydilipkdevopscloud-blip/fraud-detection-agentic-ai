"""U7.2 observability layer: the four Grafana dashboards, the new
instrumentation modules, and every wiring that feeds them.

Static/structural checks (dashboards, compose, Prometheus config, init
script) need no Docker. The metric-behavior tests run the REAL
instrumentation modules with fakes (never a broker, LLM or database).
Runtime rendering inside a live Grafana/Prometheus stack stays honestly
out of scope here — the authoring compute has no container runtime
(same scope contract as test_ha_infrastructure.py).
"""

from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path
from types import SimpleNamespace

import yaml

from fraud_platform.kafka.metrics import render_kafka_metrics
from fraud_platform.observability import agent_metrics, celery_metrics
from fraud_platform.observability import worker_metrics as worker_metrics_mod

ROOT = Path(__file__).resolve().parents[2]
DASHBOARDS = ROOT / "deploy" / "grafana" / "provisioning" / "dashboards"
COMPOSE_APP = ROOT / "deploy" / "docker-compose.yml"
COMPOSE_KAFKA_HA = ROOT / "deploy" / "docker" / "docker-compose.kafka-ha.yml"
PROMETHEUS_YML = ROOT / "deploy" / "prometheus" / "prometheus.yml"
PG_MONITOR_INIT = ROOT / "deploy" / "docker" / "postgres-monitor-init.sh"
SRC = ROOT / "src" / "fraud_platform"

# The four U7.2 dashboards + the HA dashboard that must stay separate.
# uid pinned per file — a renamed/copied dashboard fails loudly.
EXPECTED_UIDS = {
    "fraud-platform-dashboard.json": "fraud-platform-ops",
    "redis-celery-dashboard.json": "fraud-platform-redis-celery",
    "kafka-streaming-dashboard.json": "fraud-platform-kafka",
    "langgraph-agent-dashboard.json": "fraud-platform-agent-observability",
    "ha-infrastructure-dashboard.json": "fraud-platform-ha",
}
APP_DASHBOARDS = tuple(name for name in EXPECTED_UIDS if name != "ha-infrastructure-dashboard.json")
EXPECTED_PANEL_COUNTS = {
    "fraud-platform-dashboard.json": 23,  # 14 preserved + 9 new (U7.2)
    "redis-celery-dashboard.json": 21,
    "kafka-streaming-dashboard.json": 17,
    "langgraph-agent-dashboard.json": 17,
}


def _load(name: str) -> dict:
    return json.loads((DASHBOARDS / name).read_text())


def _exprs(data: dict) -> list[str]:
    return [t["expr"] for p in data["panels"] for t in p.get("targets", [])]


def _delta(counter, **labels: str) -> int:
    """Current child value (call before AND after; the difference is the
    increment — counters are process-global module state). Unlabeled
    metrics are read directly: .labels() with no names raises."""
    if not counter._labelnames:
        return int(counter._value.get())
    return int(counter.labels(**labels)._value.get())


class TestDashboards:
    def test_all_five_dashboards_valid_with_unique_pinned_uids(self):
        uids = []
        for name, uid in EXPECTED_UIDS.items():
            data = _load(name)
            assert data["uid"] == uid, name
            assert data["schemaVersion"] == 39, name
            assert data["panels"], name
            ids = [p["id"] for p in data["panels"]]
            assert len(ids) == len(set(ids)), name
            for p in data["panels"]:
                # Query-bearing panels must use the prometheus datasource.
                # (The HA dashboard's honest-N/A text panel intentionally
                # has neither datasource nor targets — it must stay as is.)
                if not p.get("targets"):
                    continue
                assert p["datasource"]["type"] == "prometheus", name
            uids.append(data["uid"])
        assert len(uids) == len(set(uids)), "uid collision across dashboards"

    def test_ops_dashboard_preserves_14_panels_and_adds_9(self):
        data = _load("fraud-platform-dashboard.json")
        assert len(data["panels"]) == EXPECTED_PANEL_COUNTS["fraud-platform-dashboard.json"]
        assert [p["id"] for p in data["panels"]] == list(range(1, 24))
        by_id = {p["id"]: p for p in data["panels"]}
        # Regression pins: pre-existing queries untouched by U7.2.
        assert by_id[1]["targets"][0]["expr"] == (
            "sum by (status) (rate(fraud_http_requests_total[5m]))"
        )
        assert by_id[14]["targets"][0]["expr"] == (
            "(time() - fraud_kafka_last_consumed_unixtime) / 60"
        )
        # New panels: availability, exporters, alerts, infra, p99.
        assert by_id[15]["targets"][0]["expr"] == 'up{job="fraud-api"}'
        assert by_id[16]["targets"][0]["expr"] == 'up{job="postgres-exporters"}'
        assert by_id[17]["targets"][0]["expr"] == 'up{job="fraud-workers"}'
        assert "histogram_quantile(0.99" in by_id[22]["targets"][0]["expr"]
        assert "node_cpu_seconds_total" in by_id[20]["targets"][0]["expr"]
        assert "node_memory_MemAvailable_bytes" in by_id[21]["targets"][0]["expr"]
        assert by_id[18]["targets"][0]["expr"] == 'count(ALERTS{alertstate="firing"})'

    def test_new_dashboard_panel_counts(self):
        for name, count in EXPECTED_PANEL_COUNTS.items():
            if name == "fraud-platform-dashboard.json":
                continue
            assert len(_load(name)["panels"]) == count, name

    def test_app_dashboard_panels_all_carry_queries(self):
        # The four U7.2 dashboards are metric dashboards: every panel
        # must query something real (no placeholder text panels).
        for name in APP_DASHBOARDS:
            for p in _load(name)["panels"]:
                assert p.get("targets"), f"{name} panel {p['id']} has no query"

    def test_every_fraud_metric_in_dashboards_exists_in_src(self):
        """No invented metrics: every fraud_* series referenced by the four
        app dashboards must be defined in src/fraud_platform (histogram
        _bucket/_sum/_count suffixes are prometheus-generated, stripped)."""
        src_text = "\n".join(p.read_text() for p in sorted(SRC.rglob("*.py")))
        for name in APP_DASHBOARDS:
            for expr in _exprs(_load(name)):
                for raw in re.findall(r"fraud_[a-z0-9_]+", expr):
                    metric = re.sub(r"_(bucket|sum|count)$", "", raw)
                    assert metric in src_text, f"{name}: {metric} not in src"

    def test_honest_unavailability_is_stated_not_faked(self):
        """The dashboards must explicitly document what is NOT instrumented
        (Sentinel quorum, Kafka JMX/quorum internals, OTel tracing)."""
        redis_dash = (DASHBOARDS / "redis-celery-dashboard.json").read_text()
        kafka_dash = (DASHBOARDS / "kafka-streaming-dashboard.json").read_text()
        agent_dash = (DASHBOARDS / "langgraph-agent-dashboard.json").read_text()
        assert "does not expose Sentinel metrics" in redis_dash
        assert "JMX" in kafka_dash and "KRaft controller-quorum internals" in kafka_dash
        assert "no OpenTelemetry" in agent_dash


class TestRegistries:
    def test_agent_registry_renders_the_full_metric_suite(self):
        agent_metrics.EXECUTIONS.labels(status="started").inc()
        agent_metrics.NODE_EXECUTIONS.labels(node="rag_evidence_retrieval", status="ok").inc()
        agent_metrics.NODE_DURATION.labels(node="rag_evidence_retrieval").observe(0.1)
        agent_metrics.WORKFLOW_DURATION.observe(0.2)
        agent_metrics.LLM_REQUESTS.labels(status="ok").inc()
        agent_metrics.RAG_RETRIEVALS.labels(status="success").inc()
        agent_metrics.REVIEW_RESUMES.labels(decision="APPROVE").inc()
        agent_metrics.WORKFLOW_OUTCOMES.labels(outcome="decided").inc()
        text = agent_metrics.render_agent_metrics().decode()
        for name in (
            "fraud_agent_executions_total",
            "fraud_agent_workflow_duration_seconds",
            "fraud_agent_workflow_outcomes_total",
            "fraud_agent_review_resumes_total",
            "fraud_agent_node_executions_total",
            "fraud_agent_node_duration_seconds",
            "fraud_agent_tool_invocations_total",
            "fraud_agent_tool_duration_seconds",
            "fraud_agent_llm_requests_total",
            "fraud_agent_llm_latency_seconds",
            "fraud_agent_llm_tokens_total",
            "fraud_agent_rag_retrievals_total",
            "fraud_agent_rag_duration_seconds",
            "fraud_agent_rag_documents_total",
            "fraud_agent_retries_total",
            "fraud_agent_errors_total",
        ):
            assert name in text, name

    def test_celery_registry_renders_task_and_worker_metrics(self):
        celery_metrics.TASKS.labels(task="fraud.process_transaction", status="started").inc()
        celery_metrics.TASK_DURATION.labels(task="fraud.process_transaction").observe(0.1)
        celery_metrics.ACTIVE.labels(task="fraud.process_transaction").inc()
        text = celery_metrics.render_celery_metrics().decode()
        for name in (
            "fraud_celery_tasks_total",
            "fraud_celery_task_duration_seconds",
            "fraud_celery_active_tasks",
            "fraud_celery_reserved_tasks",
            "fraud_celery_workers_reachable",
            "fraud_celery_workers_online",
            "fraud_celery_worker_heartbeats_total",
            "fraud_celery_worker_starts_total",
        ):
            assert name in text, name

    def test_kafka_registry_renders_client_metrics(self):
        # render_kafka_metrics was implemented but never scraped before
        # U7.2; the worker metrics endpoint now serves this registry.
        text = render_kafka_metrics()
        assert "fraud_kafka_consumer_messages_total" in text  # unlabeled → always emitted
        assert "fraud_kafka_producer_cursor_index" in text


class TestWorkerExposition:
    def test_exposition_registries_multiprocess_vs_single(self, monkeypatch, tmp_path):
        monkeypatch.delenv("PROMETHEUS_MULTIPROC_DIR", raising=False)
        assert len(worker_metrics_mod.exposition_registries()) == 3
        monkeypatch.setenv("PROMETHEUS_MULTIPROC_DIR", str(tmp_path))
        assert len(worker_metrics_mod.exposition_registries()) == 1

    def test_render_worker_metrics_concatenates_namespaces(self, monkeypatch):
        monkeypatch.delenv("PROMETHEUS_MULTIPROC_DIR", raising=False)
        celery_metrics.TASKS.labels(task="fraud.dispatch_outbox", status="started").inc()
        agent_metrics.EXECUTIONS.labels(status="failed").inc()
        text = worker_metrics_mod.render_worker_metrics().decode()
        assert "fraud_celery_tasks_total" in text
        assert "fraud_agent_executions_total" in text
        assert "fraud_kafka_consumer_messages_total" in text

    def test_api_render_metrics_appends_agent_namespace(self):
        from fraud_platform.api import metrics as api_metrics

        agent_metrics.REVIEW_RESUMES.labels(decision="ESCALATE").inc()
        text = api_metrics.render_metrics()
        assert "fraud_agent_review_resumes_total" in text
        # the API's own registry is still served on the same scrape
        assert "fraud_transactions_ingested_total" in text


class _FakeLLM:
    def __init__(self, content):
        self._content = content

    def invoke(self, message):
        if isinstance(self._content, Exception):
            raise self._content
        return SimpleNamespace(
            content=self._content,
            usage_metadata={"input_tokens": 3, "output_tokens": 5},
        )


class TestInvokeStructuredMetrics:
    def test_ok_path_counts_request_and_tokens(self):
        from pydantic import BaseModel

        from fraud_platform.investigation.reasoning import invoke_structured

        class Out(BaseModel):
            x: int

        before_ok = _delta(agent_metrics.LLM_REQUESTS, status="ok")
        before_prompt = _delta(agent_metrics.LLM_TOKENS, kind="prompt")
        llm = _FakeLLM('{"x": 1}')
        parsed, err = invoke_structured(llm, "prompt", Out)
        assert parsed is not None and err is None
        assert _delta(agent_metrics.LLM_REQUESTS, status="ok") == before_ok + 1
        assert _delta(agent_metrics.LLM_TOKENS, kind="prompt") == before_prompt + 3

    def test_degraded_path_counts_retry_and_degraded_request(self):
        from pydantic import BaseModel

        from fraud_platform.investigation.reasoning import invoke_structured

        class Out(BaseModel):
            x: int

        before_degraded = _delta(agent_metrics.LLM_REQUESTS, status="degraded")
        before_retries = int(agent_metrics.RETRIES._value.get())
        parsed, err = invoke_structured(_FakeLLM("not json"), "prompt", Out, max_retries=0)
        assert parsed is None
        assert err == "no_json_object_in_response"
        assert _delta(agent_metrics.LLM_REQUESTS, status="degraded") == before_degraded + 1
        assert int(agent_metrics.RETRIES._value.get()) == before_retries + 1

    def test_invoke_failure_counts_error_never_degraded(self):
        from pydantic import BaseModel

        from fraud_platform.investigation.reasoning import invoke_structured

        class Out(BaseModel):
            x: int

        before_failed = _delta(agent_metrics.LLM_REQUESTS, status="invoke_failed")
        before_degraded = _delta(agent_metrics.LLM_REQUESTS, status="degraded")
        before_llm_errors = _delta(agent_metrics.ERRORS, kind="llm")
        parsed, err = invoke_structured(
            _FakeLLM(RuntimeError("endpoint down")), "prompt", Out, max_retries=2
        )
        assert parsed is None
        assert err == "llm_invoke_failed"
        assert _delta(agent_metrics.LLM_REQUESTS, status="invoke_failed") == before_failed + 1
        assert _delta(agent_metrics.LLM_REQUESTS, status="degraded") == before_degraded
        assert _delta(agent_metrics.ERRORS, kind="llm") == before_llm_errors + 1


class TestRagNodeInstrumentation:
    def test_success_empty_error_skipped(self):
        from fraud_platform.investigation.nodes import rag_evidence_retrieval

        docs = [{"chunk_id": "c1", "source": "s1"}]
        before = {
            status: _delta(agent_metrics.RAG_RETRIEVALS, status=status)
            for status in ("success", "empty", "error", "skipped")
        }
        before_docs = _delta(agent_metrics.RAG_DOCUMENTS)

        out = rag_evidence_retrieval({"rag_query": "q"}, lambda q: {"documents": docs})
        assert out["retrieval_status"] == "success"
        assert _delta(agent_metrics.RAG_RETRIEVALS, status="success") == before["success"] + 1
        assert _delta(agent_metrics.RAG_DOCUMENTS) == before_docs + len(docs)

        out = rag_evidence_retrieval({"rag_query": "q"}, lambda q: {"documents": []})
        assert out["retrieval_status"] == "empty"
        assert _delta(agent_metrics.RAG_RETRIEVALS, status="empty") == before["empty"] + 1

        def _boom(q):
            raise RuntimeError("vector search down")

        out = rag_evidence_retrieval({"rag_query": "q"}, _boom)
        assert out["retrieval_status"] == "error"
        assert _delta(agent_metrics.RAG_RETRIEVALS, status="error") == before["error"] + 1
        assert _delta(agent_metrics.ERRORS, kind="rag") >= 1

        out = rag_evidence_retrieval({"validation_error": "bad"}, lambda q: {"documents": docs})
        assert out["retrieval_status"] == "skipped"
        assert _delta(agent_metrics.RAG_RETRIEVALS, status="skipped") == before["skipped"] + 1


class TestObserveNode:
    def test_ok_and_error_paths(self):
        from fraud_platform.observability.agent_metrics import observe_node

        before_ok = _delta(agent_metrics.NODE_EXECUTIONS, node="probe", status="ok")
        before_err = _delta(agent_metrics.NODE_EXECUTIONS, node="probe", status="error")
        before_wf_errors = _delta(agent_metrics.ERRORS, kind="workflow")

        assert observe_node("probe", lambda s: {"ok": s})({}) == {"ok": {}}
        assert _delta(agent_metrics.NODE_EXECUTIONS, node="probe", status="ok") == before_ok + 1

        def _boom(state):
            raise ValueError("node failed")

        import pytest

        with pytest.raises(ValueError):
            observe_node("probe", _boom)({})
        assert _delta(agent_metrics.NODE_EXECUTIONS, node="probe", status="error") == before_err + 1
        assert _delta(agent_metrics.ERRORS, kind="workflow") == before_wf_errors + 1


class TestCelerySignalHandlers:
    def test_prerun_postrun_lifecycle(self):
        task = SimpleNamespace(
            name="fraud.process_transaction",
            request=SimpleNamespace(time_start=1.0),
        )
        started = _delta(celery_metrics.TASKS, task="fraud.process_transaction", status="started")
        succeeded = _delta(
            celery_metrics.TASKS, task="fraud.process_transaction", status="succeeded"
        )
        active = _delta(celery_metrics.ACTIVE, task="fraud.process_transaction")

        celery_metrics.handle_task_prerun(task=task)
        assert (
            _delta(celery_metrics.TASKS, task="fraud.process_transaction", status="started")
            == started + 1
        )
        assert _delta(celery_metrics.ACTIVE, task="fraud.process_transaction") == active + 1

        celery_metrics.handle_task_postrun(task=task, state="SUCCESS")
        assert (
            _delta(celery_metrics.TASKS, task="fraud.process_transaction", status="succeeded")
            == succeeded + 1
        )
        assert _delta(celery_metrics.ACTIVE, task="fraud.process_transaction") == active

    def test_worker_heartbeat_and_ready(self):
        before_beats = int(celery_metrics.HEARTBEATS._value.get())
        before_starts = int(celery_metrics.WORKER_STARTS._value.get())
        celery_metrics.handle_worker_heartbeat()
        celery_metrics.handle_worker_ready()
        assert int(celery_metrics.HEARTBEATS._value.get()) == before_beats + 1
        assert int(celery_metrics.WORKER_STARTS._value.get()) == before_starts + 1

    def test_setup_is_idempotent(self):
        # worker AND beat both import celery_entry — double setup must
        # connect signals once (guarded, not double-counted).
        celery_metrics.setup_celery_metrics(SimpleNamespace())
        celery_metrics.setup_celery_metrics(SimpleNamespace())
        assert celery_metrics._setup_done is True


class TestPrometheusScrapeJobs:
    def test_four_new_jobs_with_exact_targets(self):
        data = yaml.safe_load(PROMETHEUS_YML.read_text())
        jobs = {j["job_name"]: j for j in data["scrape_configs"]}
        names = [j["job_name"] for j in data["scrape_configs"]]
        assert len(names) == len(set(names))
        assert jobs["postgres-exporters"]["static_configs"][0]["targets"] == [
            "postgres-exporter:9187"
        ]
        assert jobs["node-exporters"]["static_configs"][0]["targets"] == ["node-exporter:9100"]
        assert jobs["fraud-workers"]["static_configs"][0]["targets"] == ["worker:9808"]
        assert jobs["kafka-exporter"]["static_configs"][0]["targets"] == [
            "host.docker.internal:9308"
        ]
        # pre-existing jobs survive unchanged
        assert jobs["redis-exporters"]["static_configs"][0]["targets"] == ["redis-exporter:9121"]
        assert jobs["fraud-api"]["static_configs"][0]["targets"] == ["api:8000"]
        assert set(jobs["ha-redis-exporters"]["static_configs"][0]["targets"]) == {
            "host.docker.internal:9130",
            "host.docker.internal:9131",
        }

    def test_stale_comments_are_gone(self):
        text = PROMETHEUS_YML.read_text()
        # the pre-U7.2 honest-N/A notes that are now FALSE must not remain
        assert "runs NO exporter container" not in text
        assert "no postgres_exporter service exists" not in text
        assert "there is no separate worker exporter" not in text
        # Kafka JMX stays the ONE honest N/A, now stated as such
        assert "JMX exporter is deliberately not" in text


class TestComposeWiring:
    def test_app_stack_exporters_and_worker_multiproc(self):
        compose = yaml.safe_load(COMPOSE_APP.read_text())
        svc = compose["services"]
        assert {"redis-exporter", "postgres-exporter", "node-exporter"} <= set(svc)
        assert svc["redis-exporter"]["environment"]["REDIS_ADDR"] == "redis://redis:6379"
        assert svc["postgres-exporter"]["environment"]["DATA_SOURCE_URI"] == (
            "postgresql://postgres:5432/fraud-platform?sslmode=disable"
        )
        assert svc["postgres-exporter"]["environment"]["DATA_SOURCE_USER"] == (
            "${FRAUD_PG_MONITOR_USER:-fraud_monitor}"
        )
        # service-internal only: no host ports can clash with the HA env
        for name in ("redis-exporter", "postgres-exporter", "node-exporter"):
            assert "ports" not in svc[name], name
        # prefork-safe multiprocess metrics dir on the worker
        assert svc["worker"]["environment"]["PROMETHEUS_MULTIPROC_DIR"] == "/tmp/prom-multiproc"
        # postgres gets the least-privilege role init on fresh volumes
        assert "FRAUD_PG_MONITOR_USER" in svc["postgres"]["environment"]
        mounts = [v.split(":")[0] for v in svc["postgres"]["volumes"]]
        assert "./docker/postgres-monitor-init.sh" in mounts

    def test_kafka_ha_exporter_is_additive_sidecar(self):
        compose = yaml.safe_load(COMPOSE_KAFKA_HA.read_text())
        svc = compose["services"]
        exp = svc["kafka-ha-exporter"]
        assert exp["image"] == "danielqsj/kafka-exporter:v1.57.0"
        assert exp["environment"]["KAFKA_SERVERS"] == (
            "kafka-ha-broker-1:9092,kafka-ha-broker-2:9092,kafka-ha-broker-3:9092"
        )
        assert exp["ports"] == ["9308:9308"]
        assert set(exp["depends_on"]) == {
            "kafka-ha-broker-1",
            "kafka-ha-broker-2",
            "kafka-ha-broker-3",
        }
        # the broker cluster config is untouched (shared cluster id, ISR=2)
        for i in (1, 2, 3):
            env = svc[f"kafka-ha-broker-{i}"]["environment"]
            assert env["KAFKA_CLUSTER_ID"] == "5L6g3nShT-eMCtK--X86sw"
            assert env["KAFKA_MIN_INSYNC_REPLICAS"] == "2"
            assert env["KAFKA_PROCESS_ROLES"] == "broker,controller"

    def test_pg_monitor_init_script_least_privilege(self):
        text = PG_MONITOR_INIT.read_text()
        assert "CREATE ROLE" in text
        assert "GRANT pg_monitor" in text
        # least privilege: the role itself carries no superuser rights.
        # (The word "SUPERUSER" legitimately appears in the header
        # comment explaining its absence — pin the ROLE statement.)
        assert "WITH SUPERUSER" not in text
        result = subprocess.run(
            ["bash", "-n", str(PG_MONITOR_INIT)], capture_output=True, text=True
        )
        assert result.returncode == 0, result.stderr
