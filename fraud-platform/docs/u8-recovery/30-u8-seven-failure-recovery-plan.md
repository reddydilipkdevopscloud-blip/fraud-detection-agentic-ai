# RC-007 - Seven Application-Layer Failures: Reconciliation, Targeted Patches, Execution Plan (2026-12-22)

## 1. Reconciliation of repository findings with live diagnostics
- LIVE EVIDENCE SUPersedes repo inferences: the five app workloads (api/worker/beat/consumer/generator)
  RUN - they fail at runtime with permission errors, NOT ImagePullBackOff. The earlier hypothesis that
  they pull from the old-account ECR is DISCONFIRMED for the live cluster; the repo kustomization's
  old-account pin (sha 24f4c752...) remains a REPO-side safety risk only (never apply the repo overlay).
- Confirmed pattern: the live cluster runs the BASE manifests (plus a v1-style worker env var) WITHOUT
  the v2/v3 overlay corrections. This explains every live symptom:
  redis/prometheus/grafana permission denials (base pod templates have NO securityContext at all);
  worker multiproc dir missing (base has no volumes; the live env var came from an earlier partial
  apply of the v1 overlay, which added env+port but no volume); beat /tmp unwritable (no volume);
  node-exporter cannot start (base defect verified below).
- NEW BASE DEFECT VERIFIED (repo eks/13-monitoring.yaml, DaemonSet fraud-platform-node-exporter):
  command: [--path.procfs=/host/proc, --path.sysfs=/host/sys, --path.rootfs=/rootfs] with NO args.
  'command' overrides the image ENTRYPOINT (/bin/node_exporter) -> the container execs a flag string
  and fails. Fix: remove command, set args (ENTRYPOINT then comes from the image).
- Kafka: healthy per supplied diagnostics (3/3 Ready, quorum voters 0/1/2, full ISR) - UNTOUCHED
  throughout; RC-006 closed. postgres-exporter is the ONLY live image-pull failure; its image is
  docker.io (prometheuscommunity/postgres_exporter:v0.15.0) - NOT the old account.

## 2. Confirmed root causes vs pending (F1-F7)
| # | Workload | Status | Root cause |
| F1 | redis | CONFIRMED | base pod template has no fsGroup; redis-data PVC files not group-writable by UID 999 (container runAsUser 999) |
| F2 | worker | CONFIRMED | base has no volumes; readOnlyRootFilesystem makes /tmp unwritable; live env var present, dir absent |
| F3 | beat | CONFIRMED | base has no volumes; readOnlyRootFilesystem; celerybeat-schedule (written to /tmp) denied; pod fsGroup 10001 insufficient on read-only root fs |
| F4 | prometheus | CONFIRMED | base pod template has no securityContext; image uid 65534 vs prometheus-data PVC ownership |
| F5 | grafana | CONFIRMED | base pod template has no securityContext; image uid 472 vs grafana-data PVC ownership |
| F6 | node-exporter | CONFIRMED | flags under 'command' (no binary) instead of 'args' - verified in repo manifest |
| F7 | postgres-exporter | PENDING | ImagePullBackOff on docker.io image - DETAILED PULL REASON REQUIRED (see section 5); no fix proposed until evidence |

## 3. Patches (validated: strategic-merge simulation shows intended-only changes; uploaded + hash-verified)
| File | Target | Change | sha256 |
| 24-u8-redis-fsgroup.patch.yaml | Deployment fraud-platform-redis | pod securityContext fsGroup: 999 | 5a16625ae32562aeb709c3f602485160121acee08da77c4aae4442346e70c1aa |
| 25-u8-worker-prom-multiproc.patch.yaml | Deployment fraud-platform-worker | emptyDir prom-multiproc at /tmp/prom-multiproc | 015d2cef38d9fa12a2291b6472c8bbb38218bedffbe290a2c0b2431889164927 |
| 26-u8-beat-tmp.patch.yaml | Deployment fraud-platform-beat | emptyDir beat-tmp at /tmp | 9921c5a6cb8a306c314fceabf0a610a5dbaf4c2af1b82480e00a6c8ee8b96ec5 |
| 27-u8-prometheus-fsgroup.patch.yaml | Deployment fraud-platform-prometheus | pod securityContext fsGroup: 65534 | 16ad6f02ed0ced97389a54e862c0905f1dae1167a6b58a19828334d75d15c859 |
| 28-u8-grafana-fsgroup.patch.yaml | Deployment fraud-platform-grafana | pod securityContext fsGroup: 472 | 2ae51b894c538d823f6972595d43ae224ac9ebd32a66a8b73dc7da087e371ecb |
| 29-u8-node-exporter-args.patch.yaml | DaemonSet fraud-platform-node-exporter | remove command; args = 3 flags | e8dbf7effd3382810828333cb9eac8d47a55ff208312040ea2646ea3dfdbbfe1 |
Apply form (per file): kubectl -n fraud-platform patch <deployment|daemonset> <name> --type=strategic --patch-file <file>
Rollback per file: kubectl -n fraud-platform rollout undo <deployment|daemonset>/<name>

## 4. Overlay v4 (durable source of truth for future kustomize apply)
15-u8-overlay-corrected.yaml NOW v4, sha256 3e6ca7dcc84cbebf62fa3b52f75d7bf46847bf843ee41c0cc2cc29e28e9dcb48 (12,254 B). Only addition vs v3 (43d9a4df...):
the node-exporter JSON6902 fix (remove command / add args) - mechanically PROVEN equivalent to patch 29.
Unchanged and re-verified: resources 12 (no migrate, no topics); generator replicas-0 patch still LAST;
U8 ECR referenced exactly once; digest placeholder <U8-APP-DIGEST-REPLACE-BEFORE-APPLY> intact (pin
ff010def805d80e79cbe32979cf5ae10fac6cb04af88710d40748ecabe13e66d before any apply); zero old-account refs;
fsGroup patches x3; worker prom-multiproc + beat-tmp patches present. Docs 17/18 overlay references
updated to v4: 17 sha256 510d79417f3c3cd3535750b31494cb75beb91b17b5d5cb3254df38c945a1726b,
18 sha256 970c7ba1d9b4e1b26b0d71f164e2d390d4637147fc6b0d124fa8dac12fd6d021.
NOTE: patches 24-28 are idempotent with overlay v4 (identical values) - applying v4 later changes nothing.

## 5. Postgres-exporter (F7) - evidence REQUIRED before any fix (all read-only)
  kubectl -n fraud-platform get pods -o wide | grep postgres-exporter
  kubectl -n fraud-platform describe pod <pod> | grep -A12 'Events:'
  kubectl -n fraud-platform get pod <pod> -o jsonpath='{range .status.containerStatuses[*]}{.state.waiting.reason}\n{.state.waiting.message}\n{end}'
  kubectl -n fraud-platform get events --sort-by=.lastTimestamp | grep -iE 'pull|postgres'
Hypotheses (pending the waiting.message): (a) Docker Hub unauthenticated rate limit (429 toomanyrequests)
- most common for docker.io pulls from EKS; (b) network/egress issue; (c) tag digest problem (unlikely).
Candidate remediations once confirmed (choose one, as overlay v5 + targeted patch): mirror the image into
the U8 ECR (docker pull/tag/push in 962988651480, then patch image ref); or configure ECR pull-through
cache; or simple retry if transient. DO NOT act before evidence. Never touch account 523109313332.

## 6. PVC ownership / access-mode / security-context analysis (before any permission change)
- redis-data: RWO, 1Gi, storageClassName unset -> default gp3 (live: gp3, Bound). Container securityContext
  runAsUser 999 / runAsNonRoot. Fix = pod fsGroup 999: kubelet applies group ownership at MOUNT time
  (fsGroupChangePolicy default OnRootMismatch - recursive sync only when root dir ownership mismatches).
  This is kubelet-native ownership handling, NOT a manual chown; appendonlydir + RDB files preserved;
  no delete, no format, no recursive chown by us. 1Gi = negligible sync time.
- prometheus-data: RWO, gp3, 10Gi. Image runs uid 65534. fsGroup 65534 - same kubelet mechanism; one-time
  ownership pass over 10Gi may add startup delay on first rollout; TSDB blocks + queries.active lock preserved.
- grafana-data: RWO, gp3, 5Gi. grafana uid 472. fsGroup 472 - sqlite DB + provisioning preserved.
- worker/beat fixes use emptyDir (ephemeral) - no PVC involved, no ownership implications.
  celerybeat-schedule becomes ephemeral (recreated per pod) - accepted: it is scheduler state only.
- pg_data (postgres) and all Kafka PVCs: NOT among the failures - untouched.
- No access-mode changes needed anywhere (RWO correct for these single-replica workloads).

## 7. Deployment safety checks (read-only, run BEFORE the patch sequence)
  a) Live image references (expect ZERO old-account refs):
     kubectl -n fraud-platform get deploy,ds -o jsonpath='{range .items[*]}{.metadata.name}: {range .spec.template.spec.containers[*]}{.image} {end}{"\n"}{end}' | grep 523109313332
  b) Generator replicas (base default 1 = 25 TPS synthetic traffic; must be 0):
     kubectl -n fraud-platform get deploy fraud-platform-transaction-generator -o jsonpath='{.spec.replicas}'
     If 1: FLAG IMMEDIATELY - do not start/stop anything without explicit approval (boundary: no generator start).
  c) Repo state: repo kustomization (24f4c752...) still pins the old account - never apply from the repo;
     only the v4 overlay (after digest pin) may ever be applied, per docs 17/18 gates.

## 8. Per-resource execution plan (ORDERED; every step after approval; targeted patches only - NO broad kustomize apply)
P0  Safety checks 7a+7b (read-only) + F7 evidence (section 5) -> paste outputs for adjudication.
P1  Node-exporter: apply 29 -> rollout status daemonset/fraud-platform-node-exporter --timeout=5m
    -> verify pods Running on every node; logs show 'Listening on :9100'; no exec errors.
P2  Prometheus: apply 27 -> rollout status deployment/fraud-platform-prometheus
    -> verify /prometheus/queries.active written (logs clean); scrape targets recover.
P3  Grafana: apply 28 -> rollout status deployment/fraud-platform-grafana
    -> verify /var/lib/grafana writable (logs clean; UI loads).
P4  Redis: apply 24 -> rollout status deployment/fraud-platform-redis (strategy Recreate: brief
    single-replica outage - celery broker pause, no data loss, AOF preserved)
    -> verify: kubectl exec deploy/fraud-platform-redis -- redis-cli ping -> PONG; logs no Permission denied.
P5  Worker: apply 25 -> rollout status deployment/fraud-platform-worker
    -> verify: kubectl exec deploy/fraud-platform-worker -- ls -ld /tmp/prom-multiproc; logs clean.
P6  Beat: apply 26 -> rollout status deployment/fraud-platform-beat
    -> verify: kubectl exec deploy/fraud-platform-beat -- ls -l /tmp/celerybeat-schedule; logs clean.
P7  Postgres-exporter: AFTER F7 evidence adjudicated -> deliver targeted fix (see section 5 options).
P8  Final verification battery (pods all Running; events clean; collector 23 re-run optional) ->
    readiness gates resume (digest pin ff010def..., A2 secret keys, render + dry-run, snapshots,
    APPROVAL -> A4 apply per doc 18).

## 9. Risk assessment
- All six patches change POD TEMPLATES ONLY -> controlled rollouts; no PVC/PV mutation, no Kafka, no
  secrets, no old-account access, no generator start, no broad apply.
- Redis (P4) is the only user-visible outage: Recreate strategy, seconds-to-minutes, celery broker pause.
- Prometheus 10Gi one-time ownership sync may delay its first pod start (one-time only).
- Node-exporter DaemonSet rolls one pod per node (default maxUnavailable 1) - node metrics briefly absent.
- Every step reversible via kubectl rollout undo; PVCs untouched by rollback.

## 10. Prohibitions honored
No AWS account 523109313332 access; no PVC/PV deletion/format/recursive chown; no migration or topic
Job rerun; no transaction generator start; no secrets exposed; no broad Kustomize apply; Kafka untouched.
