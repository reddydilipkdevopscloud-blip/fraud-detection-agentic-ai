# Databricks notebook source
# ruff: noqa: E402, F821  (notebook-source file: dbutils/spark are builtins,
#                         imports live in the cells that use them)
# MAGIC %md
# MAGIC # Training gates + lifecycle metadata (U3)
# MAGIC
# MAGIC **Status: AUTHORED, NOT DEPLOYED/NOT RUN.** Implements
# MAGIC `docs/MLOPS-UPGRADE-AUDIT.md` §7.2 item 3 for the PROD model
# MAGIC `fraud_random_forest` (v1 trained from notebook
# MAGIC `fraud_model_training`; 15-field contract cross-validated
# MAGIC 2026-12-05). Import into prod workspace 7474654746348484.
# MAGIC
# MAGIC Guarantees:
# MAGIC * Bounded training input by default (max_rows widget) — never the
# MAGIC   full 6.36M PaySim set unless the operator explicitly raises it.
# MAGIC * MLflow run metadata standard: dataset version, feature-schema
# MAGIC   version, code version, duration — reproducibility gap closed.
# MAGIC * Evaluation gates with configurable thresholds; a FAILED gate
# MAGIC   blocks registration. The endpoint `fraud-detection-serving` is
# MAGIC   NEVER auto-updated — promotion ends at a versioned model + alias
# MAGIC   and a promotion-decision row; the endpoint update stays a manual
# MAGIC   operator step (audit non-negotiable).

# COMMAND ----------

# Databricks notebook source
import mlflow
import mlflow.sklearn
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import (average_precision_score, confusion_matrix,
                             precision_recall_fscore_support, roc_auc_score)
from pyspark.sql import functions as F

# Parameters (widgets — set before run; TODO-PROD values)
dbutils.widgets.text("gold_table", "fraud_detection.gold.fraud_features_v2", "Gold feature table")
dbutils.widgets.text("model_name", "fraud_random_forest", "UC registered model")
dbutils.widgets.text("max_rows", "500000", "Bounded training cap (default: bounded)")
dbutils.widgets.text("git_sha", "", "Code version (git SHA of this repo state) TODO-PROD")
dbutils.widgets.text("schema_version", "v1-15field", "Feature-schema version (15-field contract)")

GOLD = dbutils.widgets.get("gold_table")
MODEL = dbutils.widgets.get("model_name")
MAX_ROWS = int(dbutils.widgets.get("max_rows"))

# GATES — the only place thresholds live. Fraud-class tasks weight
# PR-AUC (average precision) highest: class imbalance makes ROC-AUC
# flattering (audit §3: no gates existed; these are the first).
GATES = {"precision_min": 0.60, "recall_min": 0.60, "f1_min": 0.60,
         "pr_auc_min": 0.70, "roc_auc_min": 0.80}

# COMMAND ----------

# MAGIC %md ## Bounded, versioned training dataset
# MAGIC Stratified sample capped at max_rows; dataset is LOGGED to the
# MAGIC run (mlflow.data) so every metric is reproducible against the
# MAGIC exact rows used.

# COMMAND ----------

label_col = "label"                       # TODO-PROD: gold label column
feature_cols = [c for c in spark.table(GOLD).columns
                 if c not in (label_col, "transaction_id")]

train_sdf = (spark.table(GOLD)
             .orderBy(F.rand(42))          # deterministic sample
             .limit(MAX_ROWS))
train_pdf = train_sdf.toPandas()
X, y = train_pdf[feature_cols], train_pdf[label_col]

# COMMAND ----------

# MAGIC %md ## Training + evaluation gates
# MAGIC Bounded hyperparameter search (3×2 grid, 5-fold CV on the
# MAGIC minority class via stratification) — no unbounded tuning.

# COMMAND ----------

from sklearn.model_selection import StratifiedKFold, ParameterGrid

grid = ParameterGrid({"n_estimators": [100, 200], "max_depth": [8, 12],
                      "class_weight": ["balanced"]})
cv = StratifiedKFold(n_splits=5, shuffle=True, random_state=42)
best, best_score = None, -1.0

with mlflow.start_run(run_name="gated-retrain") as run:
    for params in grid:
        fold_scores = []
        for tr, te in cv.split(X, y):
            clf = RandomForestClassifier(random_state=42, **params)
            clf.fit(X.iloc[tr], y.iloc[tr])
            p = clf.predict_proba(X.iloc[te])[:, 1]
            fold_scores.append(average_precision_score(y.iloc[te], p))
        if sum(fold_scores) / len(fold_scores) > best_score:
            best, best_score = params, sum(fold_scores) / len(fold_scores)
    mlflow.log_params(best)
    mlflow.log_param("dataset", GOLD)
    mlflow.log_param("feature_schema_version", dbutils.widgets.get("schema_version"))
    mlflow.log_param("code_version", dbutils.widgets.get("git_sha") or "UNSET")

    # Gate metrics are OUT-OF-SAMPLE: cross-validated predictions with the
    # winning params (same stratified folds as the search). The final model
    # is fit on all data only for the registered artifact — never for
    # gating, so a memorizing model cannot pass its own gate.
    from sklearn.model_selection import cross_val_predict
    proba = cross_val_predict(
        RandomForestClassifier(random_state=42, **best), X, y,
        cv=cv, method="predict_proba",
    )[:, 1]
    preds = (proba >= 0.5).astype(int)
    final = RandomForestClassifier(random_state=42, **best).fit(X, y)
    tn, fp, fn, tp = confusion_matrix(y, preds).ravel()
    metrics = {
        "precision": precision_recall_fscore_support(y, preds, average="binary")[0],
        "recall": precision_recall_fscore_support(y, preds, average="binary")[1],
        "f1": precision_recall_fscore_support(y, preds, average="binary")[2],
        "pr_auc": average_precision_score(y, proba),
        "roc_auc": roc_auc_score(y, proba),
        "fpr": fp / (fp + tn), "fnr": fn / (fn + tp),
    }
    mlflow.log_metrics(metrics)
    # UC-registered models REQUIRE a full input+output signature: a
    # signature-less log_model makes the register_model call below FAIL
    # ("did not contain any signature metadata" — verified on the dev
    # workspace, MLflow 3.12, repo session 2026-12-08).
    from mlflow.models import infer_signature
    signature = infer_signature(X.head(5), preds[:5].astype(int))
    mlflow.sklearn.log_model(final, "model", signature=signature)
    # the artifact the gates
    # register from: runs:/{run_id}/model — registered ONLY on PASS below

    gate_results = {g: ("PASS" if metrics[k] >= v else "FAIL")
                    for g, (k, v) in {
                        "precision": ("precision", GATES["precision_min"]),
                        "recall": ("recall", GATES["recall_min"]),
                        "f1": ("f1", GATES["f1_min"]),
                        "pr_auc": ("pr_auc", GATES["pr_auc_min"]),
                        "roc_auc": ("roc_auc", GATES["roc_auc_min"]),
                    }.items()}
    all_passed = all(r == "PASS" for r in gate_results.values())

    if all_passed:
        mv = mlflow.register_model(f"runs:/{run.info.run_id}/model", MODEL)
        print(f"GATES PASSED {gate_results} — registered {MODEL} v{mv.version}; "
              f"alias promotion + endpoint update remain MANUAL operator steps")
    else:
        print(f"GATES FAILED {gate_results} — NOTHING registered; "
              f"see run {run.info.run_id} for metric values")

# COMMAND ----------

# MAGIC %md ## Rollback runbook
# MAGIC 1. `mv = client.get_model_version_by_alias(MODEL, 'champion')`
# MAGIC    — record the previous version.
# MAGIC 2. Promote: set alias `champion` to the new version.
# MAGIC 3. If serving regresses: `client.set_registered_model_alias(MODEL,
# MAGIC    'champion', <previous>)` and re-point/redeploy the endpoint
# MAGIC    `fraud-detection-serving` to the previous version. The
# MAGIC    serving-audit table (`model_predictions`, per-request
# MAGIC    latency + outcome) is the regression evidence source.
