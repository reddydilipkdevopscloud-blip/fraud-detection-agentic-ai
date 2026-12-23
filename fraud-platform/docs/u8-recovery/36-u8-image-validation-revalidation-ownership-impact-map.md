# RC-007 rev3 - Image Validation, Patch Revalidation, PVC Ownership-Impact Map (2026-12-22)

## 1. F7 image validation (Docker Hub registry API - equivalent to docker manifest inspect; 2026-12-22T04:02Z)
- TARGET prometheuscommunity/postgres-exporter:v0.15.0 (canonical hyphenated): HTTP 200;
  mediaType application/vnd.docker.distribution.manifest.list.v2+json; platforms linux/amd64,
  arm64, arm, ppc64le. TAG PULLABLE: CONFIRMED (linux/amd64 present - matches EKS nodes).
- CORROBORATION prometheuscommunity/postgres_exporter:v0.15.0 (deployed underscore repo):
  HTTP 401 UNAUTHORIZED, repository pull action denied - matches the live insufficient_scope finding.
  Cause class re-confirmed: repository name error. Patch 31 (d6aea122...) is the correct minimal fix.

## 2. Patch revalidation against CURRENT base manifests (2026-12-22; rendered diffs verified intended-only)
- 31-u8-postgres-exporter-image.patch.yaml sha256 d6aea12205f868fbefb4fbe0a2f7ca4845a83a66323dee4024be5915ee81a561
  Rendered diff (ONLY field): containers[postgres-exporter].image:
  prometheuscommunity/postgres_exporter:v0.15.0 -> prometheuscommunity/postgres-exporter:v0.15.0.
  Env secretKeyRefs, port 9187, resources untouched. Tag v0.15.0 preserved.
- 29-u8-node-exporter-args.patch.yaml sha256 e8dbf7effd3382810828333cb9eac8d47a55ff208312040ea2646ea3dfdbbfe1
  Rendered diff (ONLY fields): containers[node-exporter].command REMOVED (was the 3 flags);
  .args ADDED = [--path.procfs=/host/proc, --path.sysfs=/host/sys, --path.rootfs=/rootfs].
  Image, hostPath volumeMounts, port 9100, resources untouched.
- 25-u8-worker-prom-multiproc.patch.yaml sha256 015d2cef38d9fa12a2291b6472c8bbb38218bedffbe290a2c0b2431889164927
  Rendered diff (ONLY additions): containers[worker].volumeMounts += [{prom-multiproc -> /tmp/prom-multiproc}];
  pod volumes += [{prom-multiproc, emptyDir}]. Command, envFrom, liveness probe, securityContext
  (runAsUser 10001, runAsNonRoot) untouched.
- 26-u8-beat-tmp.patch.yaml sha256 9921c5a6cb8a306c314fceabf0a610a5dbaf4c2af1b82480e00a6c8ee8b96ec5
  Rendered diff (ONLY additions): containers[beat].volumeMounts += [{beat-tmp -> /tmp}];
  pod volumes += [{beat-tmp, emptyDir}]. Command (incl. -s /tmp/celerybeat-schedule), envFrom,
  securityContext untouched.
- 32/33/34 re-read from workspace: hashes unchanged (0a271464... / 272c901a... / c030b5fc...).
  NOT applied (assessment only), per instruction.

## 3. PVC ownership-impact map (32/33/34) - assessment only; NOTHING applied
### 3.0 Common pre-state (evidence-based)
- fsGroupPolicy = ReadWriteOnceWithFSType (live P0 evidence) + NO pod fsGroup in any of the three
  base pod templates (verified) -> kubelet NEVER applied SetVolumeOwnership -> volume ownership is
  exactly what mkfs.ext4 left at provisioning: root:root, mode 0755 directories.
- Every container that ever mounted these PVCs ran as non-root (999 / 65534 / 472) -> every write
  attempt failed (the observed permission-denied errors are themselves evidence that NO file was
  ever created on these volumes by the applications).
- Expected pre-state: mount roots root:root drwxr-xr-x, essentially EMPTY. Definitive confirmation:
  each init's `ls -ln` output, logged BEFORE any chown, at apply time.

### 3.1 Patch 32 - redis (chown 999:999 /data /data/*)
- Before: /data root:root drwxr-xr-x; expected empty. appendonlydir CANNOT pre-exist (redis as 999
  never had permission to create it); /data/dump.rdb only if a root-context writer ever ran (none known).
- Exact paths changed: /data itself + each top-level entry present at init time (single-level glob
  /data/*). NO nested paths touched (appendonlydir/* is never in scope).
- Nested write needs: NONE pre-existing. Redis CREATES /data/appendonlydir itself (as 999, once
  /data is owned) and writes all AOF files inside it as 999.
- One-level chown sufficient: YES.
- Risk of changing existing user data: LOW. If AOF/RDB files exist top-level, their owner changes
  root->999 (content untouched; app's own uid = intended end state). Nested data, if it somehow
  existed, is neither modified nor fixed. Rollback (rollout undo) removes the init but does NOT
  revert ownership - disclosed; harmless since 999-ownership is the correct end state.

### 3.2 Patch 33 - prometheus (chown 65534:65534 /prometheus /prometheus/*)
- Before: /prometheus root:root drwxr-xr-x; expected empty (queries.active creation FAILED at this
  root = proof no writes ever succeeded).
- Exact paths changed: /prometheus itself + top-level entries only (single-level glob).
- Nested write needs: NONE pre-existing. Prometheus creates its entire TSDB tree at startup
  (queries.active, wal/, chunks_head/, block dirs) as 65534 after the chown.
- One-level chown sufficient: YES - CONDITIONAL. If unexpected pre-existing nested TSDB data exists
  (root-owned), it stays root-owned: readable (755/644 others r-x) but WAL appends to root-owned
  nested files would fail. Not expected on this volume (see 3.0). GUARD: the init logs `ls -ln`
  BEFORE chown - review init logs immediately after apply; if any top-level entry other than the
  expected empty root appears (wal/, chunks_head/, ULID block dirs, lock files), paste for
  adjudication before proceeding further.
- Risk of changing existing user data: LOW. Monitoring metrics only; dashboards/alerts/datasources
  live in configMap mounts (separate), NOT on this PVC. Ownership rollback: same disclosure as 3.1.

### 3.3 Patch 34 - grafana (chown 472:472 /var/lib/grafana /var/lib/grafana/*)
- Before: /var/lib/grafana root:root drwxr-xr-x; expected empty (grafana 472 never wrote).
- Exact paths changed: /var/lib/grafana itself + top-level entries only (single-level glob).
- Nested write needs: NONE pre-existing. Grafana creates grafana.db (single file at root level)
  and its working subdirs as 472 after the chown. Dashboards/datasources/alerting provisioning
  mount from configMaps (verified in base manifest volumeMounts) - NOT on this PVC.
- One-level chown sufficient: YES.
- Risk of changing existing user data: LOW. If a pre-existing root-owned grafana.db exists, it is
  chowned to 472 (content untouched; correct end state). Ownership rollback: same disclosure.
- If ANY ownership change remains unacceptable: the only zero-touch alternative is fresh empty PVCs
  (abandoning current volumes) - contradicts data preservation and is NOT recommended; state for
  completeness.

## 4. Status
Preparation and validation only. NOTHING applied; no cluster operations; no PVC/PV ownership
modified; Kafka untouched; generator untouched (replicas 0); no migration/topic Jobs; no secrets
exposed; no broad Kustomize. All four patches (31/29/25/26) validated and ready for approval;
32/33/34 assessed, NOT applied, await explicit ownership-change approval per sections 3.1-3.3.
