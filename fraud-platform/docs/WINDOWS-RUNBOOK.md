# Windows local deployment runbook (Docker Desktop + WSL2)

First-run guide for the fraud platform on Windows. NOTHING here has
been executed by Genie (no Docker daemon exists in the workspace) —
these are the exact commands for your machine.

## 0. Machine prerequisites

* Windows 10/11 64-bit with **WSL2** (`wsl --install`, then reboot;
  verify with `wsl --status` showing "Default Version: 2").
* **Docker Desktop 4.x+** with the WSL2 backend enabled (Settings →
  General → "Use the WSL 2 based engine"). Compose v2 is bundled
  (`docker compose version` should print v2.x).
* **RAM**: the stack needs ~6 GB free for Docker; 8 GB recommended.
  Your machine previously reported ~13.83 GiB usable — but do NOT
  assume that is still true. Check now: Task Manager → Performance →
  Memory ("Available"), or run `systeminfo` and read "Available Physical
  Memory". Close heavy apps before first `--build`.
* **Disk**: ≥ 10 GB free (images + volumes + build cache).
* **Ports free**: 8000 (API), 3000 (Grafana), 9090 (Prometheus).
  Check: `netstat -ano | findstr ":8000 :3000 :9090"` — no output = free.

## 1. First startup

```powershell
# extract the archive (see docs/RECOVERY.md) then:
cd C:\fraud-platform\fraud-platform\deploy
copy .env.example .env
notepad .env   # fill in real secrets — generate, do not invent:
#   python -c "import secrets; print(secrets.token_urlsafe(32))"
#   (or any password manager; one value per variable)
```

Required `.env` values (all others can keep defaults for local runs):

* `FRAUD_API_KEYS` — ingestion key(s)
* `FRAUD_REVIEWER_API_KEYS` — `your.name@example.com:KEY` (audit identity)
* `FRAUD_METRICS_API_KEYS` and `FRAUD_METRICS_API_KEY` — same value
* `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD`

```powershell
docker compose --env-file .env up -d --build
docker compose --env-file .env ps          # wait until all healthy/up
```

Startup order is automated: postgres/redis → migrate (one-shot,
 gates everything) → api/worker/beat → prometheus/grafana. First build
takes several minutes (dependency layer download).

## 2. Verification

```powershell
# API liveness + readiness
curl http://localhost:8000/health        # {"status": "ok"}
curl http://localhost:8000/ready          # 200, DB round-trip
# /metrics requires the metrics key when configured:
curl -H "X-Metrics-Key: <METRICS_KEY>" http://localhost:8000/metrics
# Prometheus
curl http://localhost:9090/-/ready        # 200
# Migration completed (gate evidence)
docker compose --env-file .env logs migrate | findstr "Running upgrade"
# Worker health
docker compose --env-file .env ps worker   # (healthy)
```

* Grafana: `http://localhost:3000` — log in with
  `GRAFANA_ADMIN_USER`/`GRAFANA_ADMIN_PASSWORD`; the "Fraud Platform —
  Operations" dashboard is auto-provisioned (data source pre-wired).

Full smoke test (ingest → investigate → human decision):

```powershell
docker compose --env-file .env exec api python -m fraud_platform.simulator `
  --url http://localhost:8000/v1/transactions --api-key <INGEST_KEY> `
  --csv data/paysim_sample.csv --max-transactions 10 --tps 2
# then open http://localhost:8000/console — paste the REVIEWER key,
# open a case, submit APPROVE/DECLINE/ESCALATE.
```

The outbox dispatches automatically (beat every 5s; investigations
 every 15s) — watch `docker compose --env-file .env logs -f worker`.

## 3. Recovery & operations

* **Logs**: `docker compose --env-file .env logs -f api` (or worker /
  beat / postgres / prometheus).
* **Restart one service**: `docker compose --env-file .env restart api`.
* **Full stack restart**: `docker compose --env-file .env restart`.
* **Stop**: `docker compose --env-file .env stop` (preserves everything).
  `docker compose --env-file .env down` also preserves data — it removes
  containers/networks but keeps named volumes (pgdata, redisdata,
  promdata, grafanadata). NEVER use `down -v` as a routine step: `-v`
  DELETES all data volumes.
* **Back up PostgreSQL** (safe, online):

```powershell
docker compose --env-file .env exec -T postgres pg_dump -U fraud fraud-platform > backup.sql
```

* **Restore** (into a freshly migrated stack; stops app writes first):

```powershell
docker compose --env-file .env stop api worker beat
docker compose --env-file .env exec -T postgres psql -U fraud -d fraud-platform < backup.sql
docker compose --env-file .env start api worker beat
```

If `backup.sql` picks up CRLF corruption, dump inside WSL instead:
`wsl docker compose --env-file .env exec -T postgres pg_dump ... > backup.sql`.

* **Failed startup?** `docker compose --env-file .env logs migrate`
  first — the migrate job gates api/worker/beat by design; the app
  services stay down until migrations succeed.
