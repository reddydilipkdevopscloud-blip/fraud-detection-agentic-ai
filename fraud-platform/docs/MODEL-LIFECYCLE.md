# Model Lifecycle — training automation, gates, drift (U3)

**Status: authored in the dev repo. Offline validation recorded in
IMPLEMENTATION_TRACKER.md's 2026-12-08 U1–U5 entry. NOT DEPLOYED,
NOT RUN — no training was executed, no metrics produced.** Covers
`docs/MLOPS-UPGRADE-AUDIT.md` §3 gaps (training triggers, metadata
standard, gates, drift).

## What was delivered

| Artifact | Covers (audit gap) |
| --- | --- |
| `deploy/databricks/pipeline2/training_gates.py` | MLflow metadata standard (dataset + feature-schema version + code version in every run); bounded 3×2 grid hyperparameter search with stratified CV; fraud-weighted evaluation gates (precision/recall/F1/PR-AUC/ROC-AUC/FPR/FNR, thresholds in ONE `GATES` dict); FAILED gate blocks registration; endpoint NEVER auto-updated — alias promotion + endpoint update stay manual operator steps; rollback runbook in-notebook |
| `deploy/databricks/pipeline2/drift_queries.sql` | Score-distribution + feature + latency drift over `model_predictions` (operational PG, schema verified from migrations 0002/0004); label-gated outcome drift clearly separated and only run when labels exist |

## Trigger configuration (operator, prod)

The audit found NO scheduled/data-triggered retraining. The gated
notebook is designed for three trigger modes the operator can wire via
the orchestration fragment (`deploy/databricks/orchestration/`):

* **scheduled** — e.g. weekly job task calling the notebook;
* **data-gated** — run after Pipeline 1's gold success via the DAB
  `depends_on` (P2 gated on P1, per audit §7.2 item 5);
* **manual** — ad-hoc run; the gates make every path safe (a bad
  model cannot register).

## Promotion + rollback procedure (prod)

1. Gates PASS → notebook registers a new `fraud_random_forest`
   version (nothing else).
2. Operator sets the `champion` alias after review.
3. Operator updates endpoint `fraud-detection-serving` to the new
   version.
4. Rollback: revert the alias, redeploy the previous version; use the
   serving-audit table (`model_predictions` per-request rows) as
   regression evidence.

## Non-negotiables honoured

* Bounded by default — the 6.36M PaySim set is never fully consumed
  unless the operator explicitly raises `max_rows`.
* The 15-field feature contract is unchanged (feature columns come
  from the gold table itself; schema version logged per run).
* No fabricated metrics — every number this artifact produces exists
  only after a real prod run; this doc claims none.
