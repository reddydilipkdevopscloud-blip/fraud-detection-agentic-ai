# U8 — Remediation Checklist

**Audit date:** 2026-12-24 · Companion to U8-DEPLOYMENT-ISSUES.md (IDs referenced below).
**Every live-cluster action is GATED: requires the listed evidence + explicit user approval. Nothing in this checklist was executed by the audit.** Ordering matters within each group; groups A (live remediation) and B (repo housekeeping, no cluster impact) are independent of each other except where noted.

---

## Group A — Live remediation (WSL execution, approval-gated, one step at a time)

| # | Action | Fixes | Preconditions / gates | Verification after |
| --- | --- | --- | --- | --- |
| A1 | **Beat patch C2** — apply delivered `u8-beat-patch.sh` (sha256 f1ec92c3…): strategic-merge fsGroup 10001 + `-s /tmp/celerybeat-schedule` on `fraud-platform-beat` | P1-1 | R2 live evidence captured (deploy jsonpath command/fsGroup/image, pod describe, `logs --previous`); battery A1 live digest confirmed | `rollout status deploy/fraud-platform-beat` 1/1; logs show scheduler started, no PermissionError |
| A2 | **Consumer group adjudication** — run R1 discriminators: `kafka-consumer-group.sh --describe --group fraud-transaction-consumer --state/--members`, raw `\| cat -A`, consumer logs | P1-5 | None (read-only) | If group Empty/no members → treat as CRITICAL: consumer loop dead despite Ready pod; adjudicate before Phase C |
| A3 | **KSM re-apply** — server-side dry-run, then `kubectl apply -f` the FIXED `18-kube-state-metrics.yaml` (sha256 7bcf5879…, `--resources=…`, /readyz on telemetry 8081) | P1-4 | Dry-run clean; RBAC already present | Deployment 1/1; `/metrics` responds on 8080; `/readyz` OK on 8081 |
| A4 | **Prometheus config refresh** — apply current `13-monitoring.yaml` (or just the `prometheus-config` CM), `rollout restart deploy/fraud-platform-prometheus` (v3.1.0 has no lifecycle reload), verify `/api/v1/targets` | P1-3 | A3 done (target must exist to go UP) | 13 targets, ALL UP incl. kube-state-metrics (was 12) |
| A5 | **Grafana recovery** — B1 rev3 inspection (selector-adapted to LIVE deployment selector, immutable spec.selector); then G2: exactly ONE non-recursive `chown 472:472 /var/lib/grafana` via temp fix pod; G3 rollout restart + `/api/health` | P1-2 | B1 rev3 transcript clean (root:root 0755, no nested data); STOP if nested data present | Grafana 1/1, `/api/health` 200, dashboards load, datasource `prometheus` attached |
| A6 | **Redis /data verification** — read-only B1-class inspection of redis-data mount ownership; if root:root and B2 not yet run: single non-recursive `chown 999:999 /data` via temp fix pod (approved scope, rev42) | P1-7 | Ownership approval recorded; fail-closed pre/post-state checks | Redis 1/1; `redis-cli ping` PONG; AOF appending |
| A7 | **Battery re-run** — Phase A battery A0–A9 (u8-phasea-g1.sh rev5, sha 441b8b68…) to re-baseline all workloads, digests, lag, DB persistence | Closes P1-5 evidence; confirms A1–A6 | A1–A6 adjudicated | All battery gates PASS; four failures from Dec 23 run cleared |
| A8 | **Phase C 10-txn smoke** — `u8-phasec-10txn.sh` (digest 5ac6f5d6 pinned, account-gated) | E2E proof | A7 PASS + beat fixed + consumer ACTIVE + user approval | 10/10 published, 0 failures, DLQ 0, lag 0, DB rows with run-id |
| A9 | **U8.6 20k load** — orchestrator in WSL repo AFTER re-pin (523109313332→962988651480, digest 620c1b90→5ac6f5d6) | Final acceptance | A8 PASS + EXPLICIT approval (never inferred) | 20000/20000 reconciled, 20 batches |

**Hard prohibitions during Group A:** no `kubectl apply -k` from repo kustomizations; no Kafka STS/PVC operations; no migrate/topics Job re-runs; generator stays 0 (except the bounded test Job); old account 523109313332 never accessed; secrets never printed; no auto-rollback — stop and adjudicate on any failure.

## Group B — Repository housekeeping (no cluster interaction; safe to do independently)

| # | Action | Fixes | Notes |
| --- | --- | --- | --- |
| B1 | **Re-pin the overlay**: adopt corrected overlay v4 content as `kustomization.yaml` in the WSL repo + build tree, fill digest placeholder from verified ECR digest (e.g. 5ac6f5d6 for worker-consistent image; confirm per-workload digests via battery A1 first) | P0-1, P0-4 | Keep: migrate-Job exclusion, topics-Job exclusion, F10 generator replicas 0. Render gates (`--load-restrictor LoadRestrictionsNone`) + dry-run before any future apply. |
| B2 | **Place corrected Kafka manifest**: copy `15-u8-kafka-11-corrected.yaml` (sha dd2b736a…) over `deploy/k8s/eks/11-kafka.yaml` in WSL repo + build tree | P0-2 | Per standing directive this was reported as a hazard, NOT modified — do it as the first step of the next sanctioned deployment flow, not before. |
| B3 | **Fix 12-kafka-topics reference drift**: keep `12-kafka-topics-fixed.yaml` in the repo for record; ensure NO overlay resource list ever includes any topics Job again | P0-3 | Topics are live-verified; re-running is prohibited by TTL/immutability mechanics. |
| B4 | **Sync 13-monitoring.yaml live-fix state into repo + overlay**: postgres-exporter image → hyphen `postgres-exporter:v0.15.0` (add a patch to overlay v4 — currently missing, P1-6); node-exporter args form (already in v4); consider adding 17/18 to the overlay resources or documenting the standalone-apply contract permanently | P1-6, P2-12 | Without B4, even a re-pinned overlay would re-break postgres-exporter. |
| B5 | **Correct `02-secrets.template.yaml`**: replace `DATABRICKS_TOKEN` with `DATABRICKS_CLIENT_ID`/`DATABRICKS_CLIENT_SECRET` (M2M contract, doc 16 v2) | P2-6 | Template must never drive readiness checks until corrected. |
| B6 | **Refresh `u74-deployment.sh`**: replace the embedded broken KSM heredoc with the fixed file reference (or delete the script — its wave logic is superseded) | P2-5 | Re-running the script today would overwrite the fixed KSM file. |
| B7 | **Rewrite RUNBOOK.md for U8**: remove old-account digest pins; document the corrected overlay flow (doc 18), standalone 17/18 applies, M2M secrets, generator=0 rule, PG backup gap | P2-9 | Keep compose-parity notes. |
| B8 | **SecurityContext hardening drafts**: add drop[ALL]/seccomp/RO-rootfs to worker/beat (with /tmp volumes), redis pod fsGroup, prometheus/grafana securityContexts — as overlay patches, validated offline | P2-1, P2-2 | Draft only; apply is future-gated work. |
| B9 | **Consolidate trees**: reconcile `fraud-u6-rebuild` (git) with `fraud-eks-build` (missing 15/16/17/18/12-fixed) and commit — one source of truth | P2-12 | Git tree currently cannot rebuild the platform. |
| B10 | **Decisions to schedule**: ingress hostname + TLS (P2-4); PG backup mechanism (P2-8); egress NetworkPolicies (P2-3); digest-pin third-party images / pull-through cache (P3-1); Alertmanager receiver (P3-4); telemetry job resume (P2-13) | P2/P3 | All are policy decisions, not code fixes. |

## Acceptance criteria for closing U8 Workstream C

* All Group A items adjudicated with transcripts (beat 1/1, consumer group Stable with members, KSM UP, Prometheus 13/13, Grafana healthy, Redis verified, battery PASS).
* Group B items B1–B5 merged (overlay re-pinned, corrected Kafka placed, monitoring synced, template corrected, u74 refreshed) — the repo can then reproduce the live cluster via the documented gated flow.
* Phase C smoke PASS, then 20k on explicit approval.
