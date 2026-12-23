# RC-007 rev2 - P0 Adjudication, F7 Correction, fsGroup Withdrawal, Revised Plan (2026-12-22)

## 1. P0 evidence adjudicated (user-supplied, read-only)
- Item 1 PASS: zero live image references to account 523109313332.
- Item 2 PASS: fraud-platform-transaction-generator replicas = exactly 0 (no synthetic traffic; not started).
- Item 3 RESOLVES ITEM 4: EBS CSI fsGroupPolicy = ReadWriteOnceWithFSType. For these RWO
  filesystem volumes, ANY pod-level fsGroup makes kubelet apply volume ownership at mount via
  SetVolumeOwnership - a RECURSIVE chown + chmod g+rwX across the ENTIRE volume. OnRootMismatch
  only avoids repeats, not the first pass. CONCLUSION: patches 24/27/28 (fsGroup) are WITHDRAWN.
  DO NOT APPLY 24 (5a16625ae...), 27 (16ad6f02...), 28 (2ae51b89...). Files retained for audit only.
- Item 3 (F7) root cause CONFIRMED: pull fails with insufficient_scope (the anonymous registry
  token cannot obtain repo:pull scope) on the deployed underscore repository
  prometheuscommunity/postgres_exporter:v0.15.0; the publisher's canonical Docker Hub repository
  is prometheuscommunity/postgres-exporter and v0.15.0 exists there. Cause class: manifest/repo
  name error - NOT rate limiting, NOT authorization config, NOT network.

## 2. F7 correction patch (31) - VALIDATED, NOT APPLIED
File 31-u8-postgres-exporter-image.patch.yaml, sha256 d6aea12205f868fbefb4fbe0a2f7ca4845a83a66323dee4024be5915ee81a561
Rendered diff (strategic-merge simulation against base 13-monitoring.yaml):
  containers[0].image: prometheuscommunity/postgres_exporter:v0.15.0
                   =>  prometheuscommunity/postgres-exporter:v0.15.0
Changed paths: spec/template/spec/containers ONLY. Tag v0.15.0 preserved exactly; container name
postgres-exporter matches; no apiVersion/kind/metadata (cannot redirect target); zero old-account refs.
Apply: kubectl -n fraud-platform patch deployment fraud-platform-postgres-exporter --type=strategic   --patch-file 31-u8-postgres-exporter-image.patch.yaml
Rollback: kubectl -n fraud-platform rollout undo deployment/fraud-platform-postgres-exporter
Optional pre-apply pullability evidence (WSL, no cluster): docker manifest inspect prometheuscommunity/postgres-exporter:v0.15.0

## 3. Non-recursive alternatives for Redis / Prometheus / Grafana (32/33/34) - VALIDATED, NOT APPLIED
Approach: one initContainer per workload, using the WORKLOAD'S OWN image (no new image dependency,
no docker.io exposure beyond what already pulls), runAsUser: 0 (init-only; the main container's
securityContext is untouched), which:
  1. prints `ls -ln` of the volume root and top-level entries BEFORE any change (scope evidence
     in init logs - paste after apply), then
  2. chowns ONLY the mount root and its top-level entries (single-level glob; NO -R, NO find).
Data preserved: chown only; no delete, no write, no format, no recursive pass.
- 32-u8-redis-data-init-chown.patch.yaml (F1, supersedes 24) sha256 0a271464816790af6aa4bd37da8d8fdf5b36b328763c41ba7e9db08b21b013f8
  init 'fix-data-ownership' (redis:7-alpine, root): ls -ln /data /data/*; chown 999:999 /data /data/*
  Evidence: Redis AOF layout is flat - appendonlydir holds only manifest + incr.aof + base.rdb at one
  level; single-level glob covers everything. Main container keeps runAsUser 999 / runAsNonRoot.
- 33-u8-prometheus-data-init-chown.patch.yaml (F4, supersedes 27) sha256 272c901aaf6d67f952f0101ba0f80b1db51f3be9aa1e0ca882919ba4c1a30078
  init (prom/prometheus:v3.1.0, root): chown 65534:65534 /prometheus /prometheus/*
  CAVEAT (disclosed): if pre-existing NESTED TSDB data exists (wal/, chunks_head/, block dirs),
  single-level chown leaves nested files root-owned - new writes work, old nested blocks stay
  unreadable. On this fresh U8 volume the failing pods never had write access (the permission
  errors prove it), so nested data is not expected; the init's `ls -ln` confirms on first run.
- 34-u8-grafana-data-init-chown.patch.yaml (F5, supersedes 28) sha256 c030b5fc1a023a574fc3c7dc9824a072f3ee0faa79662896850988529cb2fead
  init (grafana/grafana:11.4.0, root): chown 472:472 /var/lib/grafana /var/lib/grafana/*
Validation per 32/33/34 (strategic-merge simulation): ONLY spec/template/spec/initContainers added;
main containers, volumes, PVC references, ports, env all untouched; command contains no -R / find;
init image == workload image; volume name 'data' resolves to the correct PVC in each case
(redis-data / prometheus-data / grafana-data).
NOTE: these alternatives DO change ownership of the specific top-level paths listed (non-recursive).
That is the minimal ownership change needed for the apps to run as non-root; explicit user
approval is required before applying, since any ownership change on PVC paths is user-gated.

## 4. Unchanged RC-007 artifacts (re-verified intact this session)
25 worker prom-multiproc 015d2cef38d9fa12a2291b6472c8bbb38218bedffbe290a2c0b2431889164927
26 beat-tmp          9921c5a6cb8a306c314fceabf0a610a5dbaf4c2af1b82480e00a6c8ee8b96ec5
29 node-exporter    e8dbf7effd3382810828333cb9eac8d47a55ff208312040ea2646ea3dfdbbfe1
overlay v4 15-u8-overlay-corrected.yaml 3e6ca7dcc84cbebf62fa3b52f75d7bf46847bf843ee41c0cc2cc29e28e9dcb48
report 30 30-u8-seven-failure-recovery-plan.md 5e3f1e51aae09ffc6316c513dde98ebba3715522f06e91baaab9c6e4ccd5d26f
(30 sections superseded by THIS file where they conflict: fsGroup approach, F7 fix, plan order.)

## 5. DURABILITY FLAG (must do before any future kustomize apply)
Overlay v4 does NOT carry the F7 image fix. The base 13-monitoring.yaml still names the underscore
repository - a future kustomize apply would RE-APPLY the broken image. Overlay v5 must add an images
entry (or patch) for prometheuscommunity/postgres-exporter:v0.15.0. Prepare on request.

## 6. REVISED per-resource execution plan (all gated on explicit approval; targeted kubectl patch only)
P1  F7   postgres-exporter: apply 31 -> rollout status --timeout=5m -> verify: pod Running,
    no ImagePullBackOff; exporter serving :9187. (Optional pre-apply docker manifest inspect.)
P2  F6   node-exporter: apply 29 -> rollout status daemonset --timeout=5m -> pods Running on all
    nodes; logs show Listening on :9100.
P3  F2   worker: apply 25 -> rollout status -> exec ls -ld /tmp/prom-multiproc; logs clean.
P4  F3   beat: apply 26 -> rollout status -> exec ls -l /tmp/celerybeat-schedule; logs clean.
P5  F1   redis: apply 32 -> rollout status (Recreate: brief single-replica outage - celery broker
    pause, no data loss) -> redis-cli ping = PONG; appendonlydir created; PASTE INIT LOGS
    (ls -ln output) to confirm chown scope.
P6  F4   prometheus: apply 33 -> rollout status -> queries.active written, scrape targets
    recovering; paste init logs (confirm no nested data was present).
P7  F5   grafana: apply 34 -> rollout status -> logs clean, UI loads; paste init logs.
P8  Final verification battery (pods Running, events clean) -> readiness gates resume per
    docs 17/18 (digest pin ff010def..., A2 secret keys, render + dry-run, snapshots, APPROVAL
    -> A4 apply; then U8.3/8.4, U8.5 smoke, U8.6 plan-only, telemetry decision, final report).

## 7. Prohibitions honored (unchanged)
No cluster operations performed from this session; nothing applied; no account 523109313332 access;
no PVC/PV deletion/format; no recursive ownership change (withdrawn fsGroup + no -R/find commands);
no migration/topic Job rerun; no generator start (replicas 0 confirmed); no secrets exposed; no
broad Kustomize apply; Kafka untouched (healthy per user).
