# EKS Overlay Transfer — 2026-12-13

Contents: the 8 validated files of fraud-platform/deploy/k8s/eks/
(kustomization.yaml, 10-postgres.yaml, 11-kafka.yaml, 12-kafka-topics.yaml,
13-monitoring.yaml, 14-ingress-eks.yaml, grafana-datasource-eks.yaml, RUNBOOK.md).

These files are UNTRACKED in the source Databricks repo and are NOT on GitHub;
every base manifest and generator file they reference IS in commit a378e1f on
origin/kafka/real-broker-path. They were validated (strict YAML, rendered-graph
91/91 checks, bash -n) in the Databricks workspace on 2026-12-13.

## Transfer into your local checkout (Ubuntu WSL)

From the root of your local fraud-detection-agentic-ai clone, AFTER
`git pull origin kafka/real-broker-path` (so HEAD is a378e1f):

    cd fraud-platform
    tar xzf /path/to/eks-overlay-transfer-2026-12-13.tar.gz
    sha256sum -c SHA256SUMS        # all 8 lines must say OK

(If deploy/k8s/eks/ already exists locally, extract to a temp dir first and
diff — do NOT blind-overwrite existing local files.)

## Optional build smoke check (no cluster changes)

    cd fraud-platform
    kubectl kustomize deploy/k8s/eks > /dev/null && echo BUILD-OK
