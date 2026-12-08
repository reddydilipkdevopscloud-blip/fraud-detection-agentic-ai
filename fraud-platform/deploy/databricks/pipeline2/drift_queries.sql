-- Drift monitoring queries (U3) — over the app's serving-audit table.
--
-- Status: AUTHORED, NOT RUN. Schema verified from migrations 0002 +
-- 0004 (dev repo): model_predictions(transaction_ref, label,
-- probability, model_name, model_version, provider, features JSONB,
-- latency_ms, status, created_at, request_id, ...).
--
-- TARGET: the OPERATIONAL `fraud-platform` PostgreSQL (where the app
-- writes), NOT the LangGraph checkpoint DB and NOT UC. Run via the
-- app DB connection (psql / the app's read-only role). Ground-truth
-- drift: `label` is populated only once review outcomes exist — the
-- queries below compute INPUT drift from `features` unconditionally
-- and score drift from `probability`; label-dependent metrics are
-- separate and marked as such (audit: "ground-truth-label metrics only
-- when labels exist — never claimed otherwise").

-- 1. Score-distribution drift by day (works with zero labels needed):
--    compare each day's mean/std score against the trailing 30-day
--    baseline; >0.10 mean shift or >50% std change is the signal.
SELECT
  created_at::date AS day,
  count(*) AS n,
  avg(probability) AS score_mean,
  stddev_samp(probability) AS score_std,
  avg((features->>'amount')::numeric) AS amount_mean
FROM model_predictions
WHERE status = 'ok' AND created_at > now() - interval '30 days'
GROUP BY 1 ORDER BY 1;

-- 2. Feature-drift spot-check per feature (JSONB): mean + null-rate
--    per day for one feature at a time — extend the pattern to the
--    15 contract fields by swapping the key name.
SELECT
  created_at::date AS day,
  count(*) AS n,
  avg((features->>'amount')::numeric) AS f_mean,
  avg(CASE WHEN features ? 'amount' THEN 0 ELSE 1 END) AS f_missing_rate
FROM model_predictions
WHERE status = 'ok' AND created_at > now() - interval '30 days'
GROUP BY 1 ORDER BY 1;

-- 3. Provider/latency health (degradation ≠ drift but co-monitored):
SELECT
  provider, status, count(*) AS n,
  percentile_disc(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95_latency
FROM model_predictions
WHERE created_at > now() - interval '7 days'
GROUP BY 1, 2 ORDER BY 1, 2;

-- 4. LABEL-GATED outcome drift (run ONLY when review labels exist —
--    verify first: SELECT count(*) FROM model_predictions WHERE label IS NOT NULL;)
SELECT
  model_version,
  count(*) FILTER (WHERE label = 1) AS tp_fn,
  avg(CASE WHEN label = 1 THEN probability END) AS mean_score_when_fraud,
  avg(CASE WHEN label = 0 THEN probability END) AS mean_score_when_legit
FROM model_predictions
WHERE label IS NOT NULL
GROUP BY 1;

-- Scheduling: the operator wires queries 1–3 into a daily job/alert;
-- query 4 stays manual until labels are systematically present.