#!/bin/bash
# Least-privilege monitoring role for postgres_exporter (app stack, U7.2).
#
# docker-entrypoint-initdb.d executes this ONLY when pgdata is EMPTY
# (fresh volume). For an EXISTING volume, run once manually:
#   docker compose -f deploy/docker-compose.yml exec postgres \
#     psql -U fraud -d fraud-platform -c \
#     "CREATE ROLE fraud_monitor WITH LOGIN PASSWORD '<pw>'; \
#      GRANT pg_monitor TO fraud_monitor;"
# The role gets pg_monitor ONLY — no read of business tables, no write,
# no SUPERUSER (same least-privilege pattern as the HA stack's ha_monitor).
set -euo pipefail

: "${FRAUD_PG_MONITOR_USER:=fraud_monitor}"
: "${FRAUD_PG_MONITOR_PASSWORD:=fraud-drill-only}"  # dev default; override via env

if psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
     -tAc "SELECT 1 FROM pg_roles WHERE rolname='${FRAUD_PG_MONITOR_USER}'" \
     | grep -q 1; then
  echo "monitor role '${FRAUD_PG_MONITOR_USER}' already present — skipping"
  exit 0
fi

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<EOSQL
CREATE ROLE ${FRAUD_PG_MONITOR_USER} WITH LOGIN PASSWORD '${FRAUD_PG_MONITOR_PASSWORD}';
GRANT pg_monitor TO ${FRAUD_PG_MONITOR_USER};
EOSQL

echo "monitor role '${FRAUD_PG_MONITOR_USER}' created (pg_monitor only)"
