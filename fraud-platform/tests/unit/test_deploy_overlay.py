"""Unit tests: development deployment overlay + gated CD workflow.

Static YAML/text validation only — no kustomize binary, cluster,
docker, or network (the CI validate-k8s job additionally runs
`kustomize build` + `kubectl --dry-run=client` on the rendered overlay).
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]  # fraud-platform/
ROOT = REPO.parent  # git root
OVERLAY = REPO / "deploy/k8s/overlays/dev"
BASE = REPO / "deploy/k8s"
CD_WORKFLOW = ROOT / ".github/workflows/fraud-platform-cd.yml"


def _load_all(path: Path):
    return [d for d in yaml.safe_load_all(path.read_text()) if d]


class TestOverlayKustomization:
    def test_namespace_and_resources_resolve(self):
        k = yaml.safe_load((OVERLAY / "kustomization.yaml").read_text())
        assert k["namespace"] == "fraud-platform-dev"
        for res in k["resources"]:
            assert (OVERLAY / res).resolve().exists(), f"missing resource {res}"

    def test_base_namespace_secret_template_and_nginx_ingress_excluded(self):
        k = yaml.safe_load((OVERLAY / "kustomization.yaml").read_text())
        resources = k["resources"]
        # dev namespace replaces the base one; secrets templates are
        # never applied; the nginx Ingress is replaced by the Istio edge
        assert "../../00-namespace.yaml" not in resources
        assert "../../02-secrets.template.yaml" not in resources
        assert "../../08-ingress-hpa.yaml" not in resources
        assert "00-namespace-dev.yaml" in resources
        assert "10-istio-gateway.yaml" in resources

    def test_image_override_targets_placeholder_image(self):
        k = yaml.safe_load((OVERLAY / "kustomization.yaml").read_text())
        (img,) = k["images"]
        assert img["name"] == "fraud-platform"  # the base manifests' image
        assert "REPLACE_ME_GCP_PROJECT_ID" in img["newName"]
        assert "artifact registry" in img["newName"].lower() or "pkg.dev" in img["newName"]

    def test_dev_patches(self):
        k = yaml.safe_load((OVERLAY / "kustomization.yaml").read_text())
        by_target = {}
        for p in k["patches"]:
            by_target[(p["target"]["kind"], p["target"]["name"])] = p["patch"]
        # configmap: development environment + mock provider (mock is
        # refused in production by get_provider — dev must be explicit)
        cm = yaml.safe_load(by_target[("ConfigMap", "fraud-platform-config")])
        assert cm["data"]["FRAUD_ENVIRONMENT"] == "development"
        assert cm["data"]["FRAUD_SCORING_PROVIDER"] == "mock"
        for key in cm["data"]:
            assert not any(s in key.upper() for s in ("TOKEN", "PASSWORD", "KEY", "SECRET"))
        # single replicas for api + worker
        for dep in ("fraud-platform-api", "fraud-platform-worker"):
            ops = yaml.safe_load(by_target[("Deployment", dep)])
            assert {"op": "replace", "path": "/spec/replicas", "value": 1} in ops
        # NetworkPolicy: Istio gateway + GMP collectors may reach the api
        np = yaml.safe_load(by_target[("NetworkPolicy", "allow-api-ingress")])
        sources = " ".join(
            s["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"]
            for r in np["spec"]["ingress"] for s in r["from"]
        )
        assert "istio-system" in sources and "gmp-system" in sources
        assert [p["port"] for p in np["spec"]["ingress"][0]["ports"]] == [8000]


class TestDevResources:
    def test_dev_namespace(self):
        (ns,) = _load_all(OVERLAY / "00-namespace-dev.yaml")
        assert ns["kind"] == "Namespace"
        assert ns["metadata"]["name"] == "fraud-platform-dev"
        assert ns["metadata"]["labels"]["istio-injection"] == "enabled"

    def test_gateway_404s_external_metrics(self):
        docs = _load_all(OVERLAY / "10-istio-gateway.yaml")
        gw = next(d for d in docs if d["kind"] == "Gateway")
        vs = next(d for d in docs if d["kind"] == "VirtualService")
        assert all(h.startswith("REPLACE_ME") for h in gw["spec"]["servers"][0]["hosts"])
        # external /metrics is answered 404 BEFORE the catch-all route
        routes = vs["spec"]["http"]
        assert routes[0]["match"][0]["uri"]["prefix"] == "/metrics"
        assert routes[0]["directResponse"]["status"] == 404
        assert routes[-1]["match"][0]["uri"]["prefix"] == "/"
        dest = routes[-1]["route"][0]["destination"]
        assert dest["host"] == "fraud-platform-api" and dest["port"]["number"] == 80

    def test_podmonitoring_scrapes_api_metrics_keylessly(self):
        (pm,) = _load_all(OVERLAY / "11-podmonitoring.yaml")
        assert pm["kind"] == "PodMonitoring"
        assert pm["spec"]["selector"]["matchLabels"]["app.kubernetes.io/component"] == "api"
        ep = pm["spec"]["endpoints"][0]
        assert ep["port"] == "http" and ep["path"] == "/metrics"
        assert "authorization" not in ep  # dev keyless by design

    def test_pdb_selects_api(self):
        (pdb,) = _load_all(OVERLAY / "12-pdb.yaml")
        assert pdb["kind"] == "PodDisruptionBudget"
        assert pdb["spec"]["minAvailable"] == 1
        assert pdb["spec"]["selector"]["matchLabels"]["app.kubernetes.io/component"] == "api"

    def test_dev_postgres_is_in_cluster_and_isolated(self):
        docs = _load_all(OVERLAY / "20-postgres-dev.yaml")
        kinds = {d["kind"] for d in docs}
        assert kinds == {"PersistentVolumeClaim", "Deployment", "Service", "NetworkPolicy"}
        dep = next(d for d in docs if d["kind"] == "Deployment")
        assert "postgres" in dep["metadata"]["name"].lower()
        assert dep["spec"]["replicas"] == 1 and dep["spec"]["strategy"]["type"] == "Recreate"
        container = dep["spec"]["template"]["spec"]["containers"][0]
        # every credential comes from the Secret — nothing inline
        for env in container["env"]:
            assert env["valueFrom"]["secretKeyRef"]["name"] == "fraud-platform-secrets", env["name"]
        assert {"POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB"} == {
            e["valueFrom"]["secretKeyRef"]["key"] for e in container["env"]
        }
        assert "postgres:16" == container["image"]
        assert container["securityContext"]["runAsNonRoot"] is True
        svc = next(d for d in docs if d["kind"] == "Service")
        assert svc["metadata"]["name"] == "postgres"
        assert svc["spec"]["ports"][0]["port"] == 5432
        pvc = next(d for d in docs if d["kind"] == "PersistentVolumeClaim")
        assert pvc["spec"]["accessModes"] == ["ReadWriteOnce"]

    def test_dev_secret_template_placeholder_only(self):
        (secret,) = _load_all(OVERLAY / "02-secrets-dev.template.yaml")
        assert secret["kind"] == "Secret"
        data = secret["stringData"]
        for key in (
            "FRAUD_DATABASE_URL", "FRAUD_API_KEYS", "FRAUD_REVIEWER_API_KEYS",
            "POSTGRES_PASSWORD", "DATABRICKS_HOST", "DATABRICKS_TOKEN",
        ):
            assert "REPLACE_ME" in data[key], f"{key} looks like a real secret value"
        # dev database points at the in-cluster Service
        assert "REPLACE_ME" in data["FRAUD_DATABASE_URL"]
        assert "@postgres:5432/" in data["FRAUD_DATABASE_URL"]
        # metrics keys intentionally absent: dev-only keyless scrape
        assert "FRAUD_METRICS_API_KEYS" not in data
        text = (OVERLAY / "02-secrets-dev.template.yaml").read_text()
        assert "FRAUD_METRICS_API_KEYS" in text  # ...but documented


class TestBaseManifestsUntouched:
    def test_top_level_k8s_glob_unchanged(self):
        # test_deploy.py's flat glob must see only the original 10 base
        # files; everything dev-specific lives in overlays/dev/
        names = {p.name for p in BASE.glob("*.yaml")}
        assert names == {
            "00-namespace.yaml", "01-configmap.yaml", "02-secrets.template.yaml",
            "03-api-deployment.yaml", "04-worker-deployment.yaml", "05-migrate-job.yaml",
            "06-rbac.yaml", "07-networkpolicy.yaml", "08-ingress-hpa.yaml",
            "09-redis.yaml",
        }


class TestCDWorkflow:
    @pytest.fixture()
    def wf(self):
        return yaml.safe_load(CD_WORKFLOW.read_text())

    def test_manual_dispatch_only(self, wf):
        triggers = wf.get(True) or {}  # YAML parses `on` as True
        assert set(triggers) == {"workflow_dispatch"}
        assert triggers["workflow_dispatch"]["inputs"]["apply"]["default"] is False

    def test_gated_on_dev_environment(self, wf):
        for job in ("build-push", "deploy"):
            assert wf["jobs"][job]["environment"] == "dev"
        assert wf["permissions"]["id-token"] == "write"

    def test_keyless_auth_and_digest_pin(self, wf):
        text = CD_WORKFLOW.read_text()
        assert "google-github-actions/auth@v2" in text
        assert "workload_identity_provider" in text
        # no static cloud keys anywhere
        assert "GCP_SA_KEY" not in text and "credentials.json" not in text
        # the image is pinned by digest before any apply
        assert "kustomize edit set image" in text
        assert "@${{ needs.build-push.outputs.digest }}" in text

    def test_apply_steps_are_opt_in(self, wf):
        steps = wf["jobs"]["deploy"]["steps"]
        for step in steps:
            run = step.get("run", "")
            if "kubectl apply -k" in run or "delete job" in run:
                assert step.get("if") == "${{ inputs.apply }}", (
                    f"mutating step '{step.get('name')}' is not gated on inputs.apply"
                )
        gated = [s["name"] for s in steps if s.get("if") == "${{ inputs.apply }}"]
        assert gated, "no gated apply steps at all"
        assert any(s.get("if") == "${{ !inputs.apply }}" for s in steps)  # prep summary

    def test_secret_preflight_before_workloads(self, wf):
        text = CD_WORKFLOW.read_text()
        assert "get secret fraud-platform-secrets" in text
        # preflight runs before the overlay apply step
        assert text.index("get secret fraud-platform-secrets") < text.index("delete job fraud-platform-migrate")

    def test_waits_and_smoke_test(self, wf):
        text = CD_WORKFLOW.read_text()
        assert "condition=complete job/fraud-platform-migrate" in text
        assert "deploy/fraud-platform-api" in text and "/health" in text and "/ready" in text
