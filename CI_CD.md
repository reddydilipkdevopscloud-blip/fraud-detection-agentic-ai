# CI/CD — Fraud Detection Agent
> **Scope note (repository consolidation, 2026-12):** this document covers the
> **Agentic AI application** at the repository root (`fraud_agent`). The canonical
> platform implementation lives in [fraud-platform/](fraud-platform/README.md); see the
> repository [README.md](README.md) for the full map.

Status 2026-12-02: the `fraud_agent` workspace folder is **not yet
connected to a Git repository**, so the workflow files below are
prepared locally (`.github/workflows/`) and take effect once the
folder is pushed to GitHub. Both files parse as valid YAML
(verified 2026-12-02). No credentials are stored in either file.

## `.github/workflows/ci.yml` — continuous validation

Triggers: `push` and `pull_request` to `main`, plus manual
`workflow_dispatch`. NEVER deploys. Single job
(`validate-and-test`, ubuntu-latest, 20-minute timeout,
`permissions: contents: read`):

1. Checkout + Python 3.12 (pip cache).
2. Install the exact pinned dependencies from `requirements.txt`.
3. **Pin verification** — every direct pin is checked against the
   actually installed version; a mismatch fails the build.
4. `compileall` over all 11 application modules.
5. Full pytest suite (hermetic — mocks Lakebase, Model Serving,
   Vector Search and the LLM; needs no Databricks secrets).
6. **Secret scan** — fails on Databricks tokens (`dapi…`/`dpat-…`),
   private keys, or password assignments in any tracked file.
7. **UI XSS sink scan** — strips comments, then fails on
   `innerHTML` / `insertAdjacentHTML` / `document.write` / inline
   event handlers in `static/index.html`.

## `.github/workflows/deploy.yml` — manual, gated deployment prep

Trigger: **`workflow_dispatch` ONLY** (a human clicks Run). Never
on push, PR or schedule (verified: the trigger block contains only
`workflow_dispatch: {}`). The single job
(`pre-deploy-validation`) targets the `production` **environment**
and does validation + packaging ONLY:

1. Runs the full test suite again — deployment is blocked on a red
   suite.
2. Packages the source (tar.gz + SHA-256), excluding `.git`,
   `.github`, caches and `backups/`.
3. Uploads the package as a 7-day artifact for the human deployer.
4. Prints the manual deployment checklist (Lakebase endpoint,
   serving endpoint, `AUTHORIZED_REVIEWERS`, Apps GUI steps).

It does NOT deploy to Databricks, does NOT create or modify any
Databricks resource, does NOT push anywhere, and stores no
credentials.

## Approval gate (GitHub environment protection)

To enforce the human approval gate in GitHub:

1. Repo **Settings → Environments → New environment** → name it
   exactly `production`.
2. Enable **Required reviewers** and add the designated approvers.
3. Optionally restrict to the `main` branch.

Every `deploy.yml` run then stalls until an approver explicitly
approves it. This is a GitHub configuration step — it cannot be set
from inside the workflow file.

## Local-only alternative (no repo)

If the project stays outside Git, the equivalent local gate is:

```bash
pip install -r requirements.txt
python -m compileall config.py observability.py llm.py fraud_tools.py \
  rag_retriever.py lakebase_pool.py agent_state.py agent_graph.py \
  hitl.py mcp_server.py api.py
python -m pytest tests/ -p no:cacheprovider
```

All three checks pass today (2026-12-02: 81/81 tests, clean compile).