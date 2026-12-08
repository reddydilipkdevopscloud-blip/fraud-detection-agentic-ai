# Workspace-independent recovery guide

How to recover the ENTIRE project outside any Databricks workspace
(e.g. if the Free Trial / workspace becomes unavailable). The
deployment archive is fully self-contained: application source, tests,
migrations, Docker/K8s deployment files, CI, documentation, environment
templates and this guide.

## 1. Obtain the archive — BEFORE the workspace expires

The archive lives in the workspace at
`/Workspace/Users/reddydilip1984@gmail.com/fraud-platform-deployment-ready-2026-12-06.zip`.
Genie CANNOT download it to your Windows machine — you must do that
yourself while the workspace is accessible:

1. Open the Databricks workspace in your browser.
2. Browse to your user folder (reddydilip1984@gmail.com) in the
   Workspace file browser.
3. Click the ZIP → **Download** (or the ⋮ menu → Download).

Do this for all preserved archives if you want redundancy:

* `fraud-platform-deployment-ready-2026-12-06.zip` (FINAL — use this)
* `fraud-platform-final-backup-2026-12-06.zip` (identical content snapshot)
* `fraud-platform-handoff-final-2026-12-06.zip` (previous validated state)
* `fraud-platform-hardened-2026-12-06.zip` (earlier hardened state)

Until you download a copy to your machine, the project still depends
on the workspace. No automatic transfer to Windows has occurred.

## 2. Extract on Windows

PowerShell:

```powershell
Expand-Archive -Path .\fraud-platform-deployment-ready-2026-12-06.zip -DestinationPath C:\fraud-platform
```

Or in WSL2: `unzip fraud-platform-deployment-ready-*.zip -d ~/fraud-platform`.
Everything unpacks under `fraud-platform/`. No workspace-relative
paths exist in the code — the project is fully portable.

## 3. Dependency classification (what the archive contains vs. needs)

| Dependency | Status |
| --- | --- |
| Application source, tests, migrations, Docker/K8s/CI files, docs | 1 — included in the archive |
| Environment templates (`.env.example`, secrets template) | 1 — included; operator fills real values |
| PaySim sample data (`data/paysim_sample.csv`) | 1 — included |
| Runtime credentials (API/reviewer/metrics keys, Grafana, DB) | 3 — external, operator-generated (see DEPLOYMENT.md) |
| PostgreSQL / Redis | 5 — operator action: any local PostgreSQL 16 / the Compose stack provides both |
| Databricks LLM / Vector Search / serving (live mode) | 4 + 6 — cloud resources; re-creatable via docs/DATABRICKS-LIVE-INTEGRATIONS.md (approval-gated); offline mode needs none |
| Trained model artifact (`fraud_random_forest`) | 6 — NOT in the archive; lived in the old workspace registry; recreate by re-running the fraud-model training pipeline (15-field contract documented in `src/fraud_platform/scoring/features.py`) or keep using the labeled deterministic mock (dev) |
| 43 fraud-policy RAG source documents | 2/5 — re-upload needed for live RAG (old-workspace content); offline tests use fakes |
| LangGraph checkpointer | 1 — PostgreSQL tables created automatically by PostgresSaver.setup() |

## 4. Quick recovery paths

### Docker path (recommended — see docs/WINDOWS-RUNBOOK.md)

Everything (PostgreSQL, Redis, migrations, app) comes up with one
`docker compose --env-file .env up -d --build`. The runbook covers
verification and safe stop/backup.

### Bare-metal path

```bash
python -m venv .venv && .venv/Scripts/activate   # Windows
pip install -e ".[dev]"
# Provide PostgreSQL 16 somewhere and set:
set FRAUD_DATABASE_URL=postgresql+psycopg://user:pass@localhost:5432/fraud-platform
alembic upgrade head
ruff check src tests
python -m pytest tests -q          # unit only without DB URL; full with it
uvicorn fraud_platform.api.app:app
python -m fraud_platform.simulator --url http://localhost:8000/v1/transactions --api-key <INGEST_KEY> --csv data/paysim_sample.csv --max-transactions 10 --tps 2
```

Verify `GET /health` → `{"status": "ok"}`, then open
`http://localhost:8000/console` and decide a case with a reviewer key.

## 5. What is NOT recoverable if the workspace is lost first

* Any archive not yet downloaded (download step 1 is the protection).
* Genie conversation history and saved assistant memory (not project
  code — all engineering decisions are recorded in
  IMPLEMENTATION_TRACKER.md, which IS in the archive).
* Workspace-only resources: none exist beyond the files above (no
  notebooks, no UC tables, no models, no endpoints were created in
  this workspace — verified by inventory 2026-12-06).
