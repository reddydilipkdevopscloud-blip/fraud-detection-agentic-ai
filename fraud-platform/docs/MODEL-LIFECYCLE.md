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

## U6 — Retraining trigger (2026-12-10)

The audit gap "no scheduled retraining trigger" is filled at the
REPOSITORY level by `src/fraud_platform/mlops/retraining.py` plus the
`pipeline2_retraining_trigger` job (paused placeholder) in
`deploy/databricks/orchestration/databricks.yml`. Original U6 commits
were destroyed before being pushed; this is the verified rebuild —
see `U6-RECOVERY-INVENTORY.md` at the repo root.

### Trigger modes (recorded per run; none can bypass safety)

| Mode | Meaning | Extra gate |
| --- | --- | --- |
| `scheduled` | cadence owned by the (paused) job schedule | validation + 5 gates |
| `data-quality` (default) | additionally requires gold health `PASS` before anything runs | + gold DQ gate |
| `manual` | operator Run Now | validation + 5 gates — never a bypass |

### Non-negotiables (unchanged from U3)

* Thresholds live ONLY in `pipeline2/training_gates.py` `GATES`
  (0.60/0.60/0.60/0.70/0.80) — the trigger PARSES them and fails
  closed if the source is missing/unparsable; they are never
  duplicated.
* Dataset validation (fail-closed: version, min rows, positive fraud
  rows, null rate, gold health) runs BEFORE training for every mode.
* No model registers when any gate fails; a post-run consistency
  check (wrapper notebook) quarantines any version a gate-failed run
  somehow produced.
* Single-flight: file lock with TTL + stale takeover; ownership-guarded
  release; released on success AND failure. The DAB job additionally
  enforces `max_concurrent_runs: 1`.
* **Champion promotion is NOT automated anywhere** — setting the
  `champion` alias and updating `fraud-detection-serving` remain
  manual operator decisions (runbook above).

### Status

* Implemented: yes (module, wrapper notebook, DAB job, config).
* Unit-tested / integration-tested / full-suite-tested: yes — exact
  counts in IMPLEMENTATION_TRACKER.md's 2026-12-10 U6 entry.
* Configured locally: yes (repo-only).
* NOT deployed, NOT scheduled (job placeholder is PAUSED; going live
  is an explicit operator approval).
* Records land in the append-only `audit_events` table
  (`entity_type='retraining'`) via the operator record sink.
