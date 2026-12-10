# Redis exporters & read scaling — final status

**Date:** 2026-12-08 · Free Edition dev workspace.

## Verdict: PARTIAL — design + manifests + unit tests complete; cluster-side apply = PRODUCTION HANDOVER REQUIRED

## Read routing: NOT implemented, by documented design (not a defect)

* Full Redis-consumer inventory (re-verified against `src/fraud_platform/`:
  `common/config.py`, `api/metrics.py`, `worker/`): the ONLY direct Redis
  consumers are (1) the Celery broker/result backend on the primary and
  (2) scrape-time LLEN/PING probes. **No read-heavy application Redis path
  exists**, so a replica-selecting read client would be dead code with zero
  call sites — `docs/REDIS-SCALING.md` §3.1 records this decision and the
  exact activation rules for any future read path
  (`FRAUD_REDIS_READ_URLS` opt-in, staleness-tolerant reads only, never
  `broker_url`, unit tests proving broker URLs untouched).
* Broker enqueue/dequeue + result reads stay PRIMARY-only (queue correctness
  paths); verified in `config.py` (`worker_mode` inline fallback = no-Redis
  dev/test path with the same code).

## Infrastructure readiness (authored, offline-validated)

* `deploy/k8s/gke/redis-ha/`: 2-replica StatefulSet overlay, `redis-replicas`
  read Service (readiness gate on `master_link_status:up`), headless service,
  primary + per-replica exporters, `34-podmonitoring-redis-exporters.yaml`,
  `35-networkpolicy-redis-exporter.yaml` — selector isolation structurally
  proven (§3.2 of REDIS-SCALING.md).
* Unit tests: `tests/unit/test_redis_read_scaling.py` (9 passed in the
  2026-12-10 19:40Z regression; the file contains 9 tests — an earlier
  revision of this doc overstated "38", corrected 2026-12-11) proves the
  default-inert env var and untouched broker URLs.

## Operator acceptance (prod/GKE cluster — handover)

Authorization: cluster operator with kubectl access to the GKE namespace.

1. `kubectl apply -f deploy/k8s/gke/redis-ha/` (additive; original primary
   Deployment/Service untouched).
2. Verify replication: `kubectl exec <replica> -- redis-cli INFO replication`
   → `role:slave`, `master_link_status:up`.
3. Verify selectors: `kubectl get endpoints redis,redis-replicas` — no overlap.
4. Verify exporters: /metrics per exporter pod; PodMonitoring scraped by GMP.
5. Failover drill (README §Failover): bounded manual promotion; outbox
   absorbs dispatch during failover (covered by `test_outbox.py`/`test_worker.py`).

Rollback: `kubectl delete -f deploy/k8s/gke/redis-ha/` — replicas are
ephemeral (no PVCs); the primary is untouched throughout.
