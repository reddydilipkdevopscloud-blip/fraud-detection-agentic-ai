# Pipeline 2 — gated training governance acceptance (controlled run)

**Date:** 2026-12-08 · dev workspace.

## Verdict: PASS on dev (PASS-gate registers, FAIL-gate registers nothing) — prod gold training = PRODUCTION HANDOVER REQUIRED

## Executed evidence (real MLflow run; 600-row synthetic sample — never the 6.36M gold)

The exact gate logic of `deploy/databricks/pipeline2/training_gates.py`
(thresholds precision/recall/f1 ≥ .60, pr_auc ≥ .70, roc_auc ≥ .80;
StratifiedKFold(5, shuffle, seed 42); bounded grid; OUT-OF-SAMPLE metrics
via cross_val_predict) executed twice in experiment
`/Users/reddydilip1984@gmail.com/fraud-gates-dev-acceptance`:

* **PASS case** (signal-bearing features): precision .875, recall .860,
  f1 .867, pr_auc .937, roc_auc .964 → GATE PASS → exactly ONE model
  version registered: `workspace.fraud_platform_dev.fraud_rf_dev_acceptance`
  v1 (READY), `champion` alias set (alias promotion path proven; clearly-dev
  name; the PROD model was never touched).
* **FAIL case** (labels shuffled → no signal): roc_auc .505, f1 .232,
  pr_auc .392 → GATE FAIL → NOTHING registered (fail-closed confirmed:
  registered versions stayed at 1; the FAIL run exists in MLflow with
  `gates=FAIL` tag for audit).

## Defect found & fixed (fixed in the notebook itself)

* **UC model registration REQUIRES an input+output model signature**: the
  original `mlflow.sklearn.log_model(final, "model")` made the PASS-path
  `register_model` fail with "did not contain any signature metadata"
  (reproduced live, then fixed). The notebook now infers the signature
  (`infer_signature(X.head(5), preds[:5])`) before logging — verified: the
  signed registration succeeded.

## Production handover

Import into prod; set widgets (gold_table `fraud_detection.gold.fraud_features_v2`,
model_name, max_rows cap, git_sha, schema_version). The gate thresholds stay
as-is unless re-approved; alias promotion + endpoint update remain MANUAL
operator steps by design. Authorization: prod workspace owner + model
registry rights. Rollback: champion-alias runbook (notebook §Rollback) —
re-point `champion` to the previous version; the serving-audit table is the
regression evidence source. Dev artifacts (experiment + dev model) are
deletable without touching prod.
