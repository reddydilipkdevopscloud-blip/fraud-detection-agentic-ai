"""Unit tests: deployment artifacts (Phase 10) — Celery entrypoint,
Dockerfile, docker-compose, Prometheus config, K8s manifests.

Everything is YAML-parsed / imported — no cluster, no docker, no broker
(the Celery app builds lazily and connects nowhere at import time)."""

from __future__ import annotations
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
DEPLOY = REPO / "deploy"


class TestCeleryEntrypoint:
    def test_tasks_registered_and_beat_scheduled(self):
        from fraud_platform.worker.celery_entry import app

        for name in (
            "fraud.process_transaction",
            "fraud.dispatch_outbox",
            "fraud.process_investigations",
        ):
            assert name in app.tasks

        schedule = app.conf.beat_schedule
        assert set(schedule) == {"fraud-dispatch-outbox", "fraud-process-investigations"}
        assert schedule["fraud-dispatch-outbox"]["task"] == "fraud.dispatch_outbox"
        assert schedule["fraud-dispatch-outbox"]["schedule"] == 5.0
        assert (
            schedule["fraud-process-investigations"]["task"]
            == "fraud.process_investigations"
        )

    def test_dispatcher_publisher_matches_registered_task(self):
        # The outbox publisher sends by task NAME; it must resolve to the
        # registered task (not an unregistered name Celery would drop).
        from fraud_platform.worker.celery_entry import app
        from fraud_platform.worker.dispatcher import make_celery_publisher

        publisher = make_celery_publisher(app)
        assert app.tasks["fraud.process_transaction"].name == "fraud.process_transaction"
        assert callable(publisher)


class TestDockerfile:
    def test_production_hardening(self):
        text = (DEPLOY / "Dockerfile").read_text()
        assert "FROM python:3.12-slim" in text
        assert "USER fraud" in text  # non-root runtime
        assert "HEALTHCHECK" in text
        assert "EXPOSE 8000" in text
        # No accidental Python-syntax lines in the Dockerfile
        assert '"""' not in text

    def test_build_context_paths_exist(self):
        """Every COPY source is relative to the compose build context
        (repo root, per the x-app anchor) — a missing path fails the
        docker build with an opaque error; catch it here instead."""
        text = (DEPLOY / "Dockerfile").read_text()
        sources = []
        for line in text.splitlines():
            if line.startswith("COPY "):
                tokens = line.split()[1:-1]  # drop COPY + the destination
                assert tokens, f"unparseable COPY line: {line}"
                sources.extend(tokens)
        assert sources, "no COPY lines parsed"
        for src in sources:
            assert (REPO / src).exists(), f"COPY source missing from build context: {src}"

        # compose runs from deploy/; every built service uses the repo
        # root as context + deploy/Dockerfile as the dockerfile
        import yaml

        compose = yaml.safe_load((DEPLOY / "docker-compose.yml").read_text())
        build = compose["x-app"]["build"]
        assert build["context"] == ".."
        assert build["dockerfile"] == "deploy/Dockerfile"
        for name, svc in compose["services"].items():
            if "build" in svc:
                assert svc["build"] == {
                    "context": "..",
                    "dockerfile": "deploy/Dockerfile",
                }, name


class TestCompose:
    @pytest.fixture()
    def compose(self):
        import yaml

        return yaml.safe_load((DEPLOY / "docker-compose.yml").read_text())

    def test_all_services_present(self, compose):
        services = compose["services"]
        # U7.2 added the three exporter sidecars (redis / postgres / node)
        # — service-internal ports only, no host ports.
        assert set(services) == {
            "postgres", "redis", "migrate", "api", "worker", "beat",
            "prometheus", "grafana",
            "redis-exporter", "postgres-exporter", "node-exporter",
        }

    def test_healthchecks_and_gates(self, compose):
        services = compose["services"]
        for name in ("postgres", "redis", "api", "worker", "prometheus"):
            assert services[name].get("healthcheck"), f"{name} missing healthcheck"

        # every app role waits for the one-shot migration to COMPLETE
        # successfully (beat tasks hit tables within seconds of startup)
        for role in ("api", "worker", "beat"):
            depends = services[role]["depends_on"]
            assert depends["migrate"] == {
                "condition": "service_completed_successfully"
            }, role

        # Graceful shutdown windows for the drain-sensitive services
        assert services["api"]["stop_grace_period"] == "30s"
        assert services["worker"]["stop_grace_period"] == "30s"

    def test_roles_share_one_image(self, compose):
        services = compose["services"]
        base_image = services["api"]["image"]
        for role in ("migrate", "worker", "beat"):
            assert services[role]["image"] == base_image

        # api has NO explicit command: it inherits the image CMD
        # (uvicorn, set in the Dockerfile — asserted in TestDockerfile)
        assert "command" not in services["api"]
        assert "worker" in services["worker"]["command"]
        assert "beat" in services["beat"]["command"]
        assert "alembic" in services["migrate"]["command"]


class TestPrometheusConfig:
    def test_scrapes_api_metrics(self):
        import yaml

        cfg = yaml.safe_load((DEPLOY / "prometheus" / "prometheus.yml").read_text())
        jobs = {j["job_name"]: j for j in cfg["scrape_configs"]}
        assert "fraud-api" in jobs
        assert jobs["fraud-api"]["metrics_path"] == "/metrics"
        assert jobs["fraud-api"]["static_configs"][0]["targets"] == ["api:8000"]


class TestK8sManifests:
    @pytest.fixture()
    def docs(self):
        import yaml

        out = []
        for f in sorted((DEPLOY / "k8s").glob("*.yaml")):
            out.extend(yaml.safe_load_all(f.read_text()))
        return [d for d in out if d]

    def test_expected_kinds_present(self, docs):
        kinds = [d["kind"] for d in docs]
        for expected in (
            "Namespace", "ConfigMap", "Secret", "Job", "ServiceAccount",
            "Role", "Ingress", "HorizontalPodAutoscaler",
            "PersistentVolumeClaim",
        ):
            assert expected in kinds, f"missing {expected}"
        # api + worker + beat + redis deployments
        assert kinds.count("Deployment") == 4
        assert kinds.count("Service") == 2  # api + redis
        assert kinds.count("NetworkPolicy") == 3

    def test_all_namespaced_objects_in_our_namespace(self, docs):
        for d in docs:
            if d["kind"] != "Namespace":
                assert d["metadata"].get("namespace") == "fraud-platform", d["kind"]

    def test_api_deployment_probes_resources_security(self, docs):
        dep = next(
            d for d in docs
            if d["kind"] == "Deployment" and d["metadata"]["name"] == "fraud-platform-api"
        )
        spec = dep["spec"]["template"]["spec"]
        container = spec["containers"][0]
        assert "livenessProbe" in container and "readinessProbe" in container
        assert "resources" in container
        sc = container["securityContext"]
        assert sc["runAsNonRoot"] is True and sc["runAsUser"] == 10001
        assert spec["automountServiceAccountToken"] is False

    def test_beat_is_singleton(self, docs):
        beat = next(
            d for d in docs
            if d["kind"] == "Deployment" and d["metadata"]["name"] == "fraud-platform-beat"
        )
        assert beat["spec"]["replicas"] == 1
        assert beat["spec"]["strategy"]["type"] == "Recreate"

    def test_secrets_template_is_placeholder_only(self, docs):
        secret = next(d for d in docs if d["kind"] == "Secret")
        for key, value in secret["stringData"].items():
            assert "REPLACE_ME" in value, f"{key} looks like a real secret value"

    def test_configmap_has_no_secret_material(self, docs):
        cm = next(d for d in docs if d["kind"] == "ConfigMap")
        for key in cm["data"]:
            assert not any(s in key.upper() for s in ("TOKEN", "PASSWORD", "KEY", "SECRET"))

    def test_redis_is_available_to_all_broker_users(self, docs):
        """The configmap broker/backend URLs must resolve to the Redis
        Service, and api/worker/beat all consume the configmap."""
        cm = next(d for d in docs if d["kind"] == "ConfigMap")
        for key in ("FRAUD_BROKER_URL", "FRAUD_RESULT_BACKEND"):
            assert cm["data"][key].startswith("redis://redis:6379/"), key

        svc = next(
            d for d in docs
            if d["kind"] == "Service" and d["metadata"]["name"] == "redis"
        )
        assert svc["spec"]["ports"][0]["port"] == 6379

        # every broker consumer (api/worker/beat) mounts the configmap
        for name in ("fraud-platform-api", "fraud-platform-worker", "fraud-platform-beat"):
            dep = next(
                d for d in docs
                if d["kind"] == "Deployment" and d["metadata"]["name"] == name
            )
            env_from = dep["spec"]["template"]["spec"]["containers"][0]["envFrom"]
            sources = [e.get("configMapRef", {}).get("name") for e in env_from]
            assert "fraud-platform-config" in sources, name

    def test_redis_deployment_hardened_and_persistent(self, docs):
        dep = next(
            d for d in docs
            if d["kind"] == "Deployment" and d["metadata"]["name"] == "fraud-platform-redis"
        )
        assert dep["spec"]["replicas"] == 1
        assert dep["spec"]["strategy"]["type"] == "Recreate"  # RWO volume
        container = dep["spec"]["template"]["spec"]["containers"][0]
        assert "--appendonly" in container["args"]  # broker durability
        assert "livenessProbe" in container and "readinessProbe" in container
        assert "resources" in container
        sc = container["securityContext"]
        assert sc["runAsNonRoot"] is True and sc["allowPrivilegeEscalation"] is False
        # AOF data lands on the PVC, not the container filesystem
        mounts = container["volumeMounts"]
        assert any(m["mountPath"] == "/data" for m in mounts)

        pvc = next(d for d in docs if d["kind"] == "PersistentVolumeClaim")
        assert pvc["metadata"]["name"] == "redis-data"
        assert pvc["spec"]["accessModes"] == ["ReadWriteOnce"]
        # the deployment actually references that PVC
        volumes = dep["spec"]["template"]["spec"]["volumes"]
        assert any(
            v.get("persistentVolumeClaim", {}).get("claimName") == "redis-data"
            for v in volumes
        )

    def test_only_persistent_component_is_redis(self, docs):
        """Postgres is external (managed) in the K8s deployment — no
        database StatefulSet/PVC should exist to drift from that."""
        pvcs = [d for d in docs if d["kind"] == "PersistentVolumeClaim"]
        assert len(pvcs) == 1 and pvcs[0]["metadata"]["name"] == "redis-data"
        names = [d["metadata"]["name"] for d in docs if d["kind"] == "Deployment"]
        assert not any("postgres" in n.lower() for n in names)


class TestEnvExample:
    def test_documents_required_variables(self):
        text = (DEPLOY / ".env.example").read_text()
        for var in (
            "FRAUD_DATABASE_URL", "FRAUD_API_KEYS", "FRAUD_WORKER_MODE",
            "FRAUD_BROKER_URL", "FRAUD_CHECKPOINT_BACKEND", "FRAUD_SCORING_PROVIDER",
        ):
            assert var in text
        # No real credentials in the template
        assert "dapi" not in text
