#!/usr/bin/env bash
# U8 PHASE A + G1 - consolidated WSL execution script (rev5, part 1 of 2)
# Executes: A0-A9 read-only battery, 20K read-only reference inventory, Grafana B1 inspection (G1).
# STOPS AFTER G1. The 10-transaction Job (Phase C) is a SEPARATE execution (u8-phasec-10txn.sh),
# run only after the B1 evidence is reviewed and Grafana G2/G3 is adjudicated.
# This script creates NO application resources and changes NO workloads, PVCs, PVs, databases
# or dashboards. (G1's B1 script creates one temporary, self-cleaning, read-only diagnostic pod.)
# Syntax validation: bash -n <this-file>
set -uo pipefail
NS=fraud-platform
TS=$(date -u +%Y%m%d-%H%M%S)
LOG="$HOME/u8-acceptance-$TS.log"
exec > >(tee "$LOG") 2>&1
CRIT=(); WARN=()
ok(){ echo "PASS: $*"; }
crit(){ echo "CRITICAL-FAIL: $*"; CRIT+=("$*"); }
warn(){ echo "WARNING: $*"; WARN+=("$*"); }
say(){ echo; echo "===== $* ====="; }
num(){ case "$1" in ''|*[!0-9]*) return 1;; *) return 0;; esac; }
lagof(){ printf '%s\n' "$1" | awk 'NR==1{for(i=1;i<=NF;i++) if($i=="LAG") c=i; if(!c) f=1} NR>1 && c {rows++; v=$c; if(v !~ /^[0-9]+$/) f=1; else s+=v} END{if(!f && rows>0) print s+0; else print "MALFORMED"}'; }
dlqtotal(){ printf '%s\n' "$1" | awk -F: 'BEGIN{ok=1; n=0} NF!=3{ok=0; next} {gsub(/[[:space:]\r]/,"",$1); gsub(/[[:space:]\r]/,"",$2); gsub(/[[:space:]\r]/,"",$3); if($1!="fraud.transactions.dlq"){ok=0; next} if($2!~/^[0-9]+$/ || $3!~/^[0-9]+$/){ok=0; next} if($2!="0" && $2!="1" && $2!="2"){ok=0; next} if(seen[$2]++){ok=0; next} s+=$3+0; n++} END{if(ok && n==3) print s+0; else print "MALFORMED"}'; }

# ---------------- A0 identity gates (abort-all) ----------------
say "A0 identity gates"
ACC=$(aws --profile fraud-platform-new sts get-caller-identity --query Account --output text 2>/dev/null) || ACC=none
CTX=$(kubectl config current-context 2>/dev/null) || CTX=none
echo "account=$ACC  context=$CTX"
[ "$ACC" = "962988651480" ] || { echo "CRITICAL-FAIL: A0 account=$ACC (expected 962988651480) - ABORTING"; exit 1; }
[ "$CTX" = "arn:aws:eks:ap-southeast-2:962988651480:cluster/fraud-platform-sydney" ] || { echo "CRITICAL-FAIL: A0 context=$CTX - ABORTING"; exit 1; }
ok "identity gates: account 962988651480 + EKS context fraud-platform-sydney"

# ---------------- A1 inventory, readiness, image digests (read-only) ----------------
say "A1 inventory, readiness, image digests"
kubectl -n $NS get deploy,sts,ds | tee /tmp/u8-inv.txt || crit "A1 inventory command failed"
kubectl -n $NS get deploy,sts,ds -o custom-columns='NAME:.metadata.name,SPEC:.spec.replicas,READY:.status.readyReplicas,IMAGES:.spec.template.spec.containers[*].image' | tee /tmp/u8-images.txt || crit "A1 image capture failed"
grep -q 523109313332 /tmp/u8-images.txt && crit "A1 historical-account image reference present" || ok "no historical-account image references"
WSPEC=$(kubectl -n $NS get deploy fraud-platform-worker -o jsonpath='{.spec.replicas}')
WREADY=$(kubectl -n $NS get deploy fraud-platform-worker -o jsonpath='{.status.readyReplicas}')
WIMG=$(kubectl -n $NS get deploy fraud-platform-worker -o jsonpath='{.spec.template.spec.containers[0].image}')
echo "worker spec=$WSPEC ready=$WREADY image=$WIMG"
num "$WSPEC" && num "$WREADY" && [ "$WSPEC" != "0" ] && [ "$WSPEC" = "$WREADY" ] && ok "worker ready $WREADY/$WSPEC" || crit "A1 worker readiness spec=$WSPEC ready=$WREADY"
case "$WIMG" in *5ac6f5d6298f811cad12544b414601cda7470bad31501c78b6ea632e04497574*) ok "worker digest 5ac6f5d6 confirmed";; *) crit "A1 worker image is not the deployed digest: $WIMG";; esac
ASPEC=$(kubectl -n $NS get deploy fraud-platform-api -o jsonpath='{.spec.replicas}')
AREADY=$(kubectl -n $NS get deploy fraud-platform-api -o jsonpath='{.status.readyReplicas}')
num "$ASPEC" && num "$AREADY" && [ "$ASPEC" != "0" ] && [ "$ASPEC" = "$AREADY" ] && ok "api ready $AREADY/$ASPEC" || crit "A1 api readiness spec=$ASPEC ready=$AREADY"
NDES=$(kubectl -n $NS get ds -l app.kubernetes.io/name=node-exporter -o jsonpath='{.items[0].status.desiredNumberScheduled}')
NREADY=$(kubectl -n $NS get ds -l app.kubernetes.io/name=node-exporter -o jsonpath='{.items[0].status.numberReady}')
num "$NDES" && num "$NREADY" && [ "$NDES" -ge 1 ] && [ "$NREADY" = "$NDES" ] && ok "node-exporter DS $NREADY/$NDES" || { crit "A1 node-exporter DS ready=${NREADY:-?} desired=${NDES:-?}"; NREADY=1; }

# ---------------- A2 API health with real HTTP status codes (read-only) ----------------
say "A2 API health/readiness - actual HTTP status codes"
if kubectl -n $NS exec -i deploy/fraud-platform-api -- python - <<'PYEOF'
import urllib.request, urllib.error, sys
codes = []
for p in ("health", "ready", "healthz"):
    try:
        r = urllib.request.urlopen("http://localhost:8000/" + p, timeout=10)
        codes.append((p, r.status)); print(p, r.status, r.read().decode()[:200])
    except urllib.error.HTTPError as e:
        codes.append((p, e.code)); print(p, e.code, "HTTPError")
    except Exception as e:
        codes.append((p, None)); print(p, "ERR", str(e)[:120])
twoxx = [c for _, c in codes if c and 200 <= c < 300]
fivexx = [c for _, c in codes if c and c >= 500]
sys.exit(0 if (twoxx and not fivexx) else 1)
PYEOF
then ok "API health: 2xx served, no 5xx on any probed path"; else crit "A2 API health failed (no 2xx or a 5xx observed - see codes above)"; fi

# ---------------- A3 Kafka: sts + quorum (robust 3.9 parse) + exact topics + DLQ baseline ----------------
say "A3 Kafka brokers, KRaft quorum, topics, DLQ baseline"
KREADY=$(kubectl -n $NS get sts fraud-platform-kafka -o jsonpath='{.status.readyReplicas}')
num "$KREADY" && [ "$KREADY" = "3" ] && ok "kafka sts 3/3 ready" || crit "A3 kafka sts ready=${KREADY:-none} (expected 3)"
KB=""
kubectl -n $NS exec fraud-platform-kafka-0 -- ls /opt/kafka/bin/kafka-topics.sh >/dev/null 2>&1 && KB=/opt/kafka/bin
[ -z "$KB" ] && KB=$(kubectl -n $NS exec fraud-platform-kafka-0 -- sh -c 'x=$(command -v kafka-topics.sh) && dirname "$x"' 2>/dev/null || true)
if [ -n "$KB" ]; then ok "kafka CLI resolved at $KB"; else crit "A3 kafka CLI path unresolved in broker pod"; fi
TLIST=""; QOUT=""; TDESC=""
if [ -n "$KB" ]; then
  if QOUT=$(kubectl -n $NS exec fraud-platform-kafka-0 -- "$KB/kafka-metadata-quorum.sh" --bootstrap-server kafka:9092 describe --status); then echo "$QOUT"; else crit "A3 quorum describe command failed"; fi
  printf '%s\n' "$QOUT" > /tmp/u8-quorum.txt
  NV=$(python3 - <<'PYEOF'
import json
text = open("/tmp/u8-quorum.txt").read().replace("\r", "")
i = text.find("CurrentVoters")
if i < 0:
    print("MALFORMED"); raise SystemExit
j = text.find("[", i)
if j < 0:
    print("MALFORMED"); raise SystemExit
depth = 0; end = -1
for idx in range(j, len(text)):
    ch = text[idx]
    if ch == "[": depth += 1
    elif ch == "]":
        depth -= 1
        if depth == 0:
            end = idx; break
if end < 0:
    print("MALFORMED"); raise SystemExit
try:
    arr = json.loads(text[j:end+1])
except Exception:
    print("MALFORMED"); raise SystemExit
if not isinstance(arr, list) or not arr:
    print("MALFORMED"); raise SystemExit
voters = [v for v in arr if isinstance(v, dict) and "id" in v]
print(len(voters) if len(voters) == len(arr) else "MALFORMED")
PYEOF
)
  if num "$NV" && [ "$NV" -ge 3 ]; then ok "KRaft quorum healthy: $NV voters (CurrentVoters JSON parsed)"; else crit "A3 quorum output missing/malformed/under-populated (voters=${NV:-none}, expected >=3)"; fi
  if TLIST=$(kubectl -n $NS exec fraud-platform-kafka-0 -- "$KB/kafka-topics.sh" --bootstrap-server kafka:9092 --list); then echo "topics:"; echo "$TLIST"; else crit "A3 topic list command failed"; fi
  if TDESC=$(kubectl -n $NS exec fraud-platform-kafka-0 -- "$KB/kafka-topics.sh" --bootstrap-server kafka:9092 --describe); then echo "$TDESC"; else crit "A3 topic describe command failed"; fi
  for t in fraud.transactions.raw fraud.transactions.validated fraud.predictions.completed fraud.investigations.triggered fraud.decisions.completed fraud.transactions.dlq; do
    printf '%s\n' "$TLIST" | grep -qx "$t" || crit "A3 expected topic missing: $t"
  done
  NTL=$(printf '%s\n' "$TLIST" | grep -c . )
  [ "$NTL" = "6" ] && ok "exactly six expected topics present" || warn "topic count=$NTL (expected 6) - extras above"
  pchk(){ printf '%s\n' "$TDESC" | awk -v t="$1" -v p="$2" '$1=="Topic:" && $2==t {for(i=1;i<=NF;i++){if($i=="PartitionCount:") pc=$(i+1); if($i=="ReplicationFactor:") rf=$(i+1)} if(pc==p && rf=="3") found=1} END{exit found?0:1}'; }
  pchk fraud.transactions.raw 6 && ok "raw 6p RF3" || crit "A3 fraud.transactions.raw partition/RF wrong"
  pchk fraud.transactions.validated 6 && ok "validated 6p RF3" || crit "A3 fraud.transactions.validated partition/RF wrong"
  pchk fraud.predictions.completed 6 && ok "predictions 6p RF3" || crit "A3 fraud.predictions.completed partition/RF wrong"
  pchk fraud.investigations.triggered 6 && ok "investigations 6p RF3" || crit "A3 fraud.investigations.triggered partition/RF wrong"
  pchk fraud.decisions.completed 6 && ok "decisions 6p RF3" || crit "A3 fraud.decisions.completed partition/RF wrong"
  pchk fraud.transactions.dlq 3 && ok "dlq 3p RF3" || crit "A3 fraud.transactions.dlq partition/RF wrong"
  DLQEND=""; DLQ_AVAIL=0
  if kubectl -n $NS exec fraud-platform-kafka-0 -- ls "$KB/kafka-get-offsets.sh" >/dev/null 2>&1; then
    DLQ_AVAIL=1
    if DOUT=$(kubectl -n $NS exec fraud-platform-kafka-0 -- "$KB/kafka-get-offsets.sh" --bootstrap-server kafka:9092 --topic fraud.transactions.dlq --time -1); then
      DLQEND=$(dlqtotal "$DOUT")
      if num "$DLQEND"; then
        echo "pre-existing DLQ end-offset total: $DLQEND (topic + partitions 0,1,2 + offsets all validated)"
        [ "$DLQEND" -gt 0 ] && warn "DLQ not empty: $DLQEND PRE-EXISTING messages (recorded; not test failures)"
      else warn "DLQ offset output malformed/empty/partial - pre-existing count UNKNOWN (not treated as zero)"; DLQEND=""; fi
    else warn "DLQ offset read FAILED - pre-existing count UNKNOWN"; fi
  else warn "kafka-get-offsets.sh not found in broker pod - DLQ offset check unavailable (UNKNOWN)"; fi
fi

# ---------------- A4 generator steady state (read-only; generator NOT started) ----------------
say "A4 transaction generator steady state"
GEND=$(kubectl -n $NS get deploy -l app.kubernetes.io/component=transaction-generator -o jsonpath='{.items[0].metadata.name}')
if [ -z "$GEND" ]; then warn "generator Deployment absent - treated as replicas 0 (adjudicate on paste-back)"; else
  GSPEC=$(kubectl -n $NS get deploy "$GEND" -o jsonpath='{.spec.replicas}')
  [ "$GSPEC" = "0" ] && ok "generator $GEND replicas=0 (not started)" || crit "A4 generator replicas=$GSPEC (expected 0)"
fi

# ---------------- A5 consumer + lag (fail-closed parsing) ----------------
say "A5 consumer readiness + group lag"
CONS=$(kubectl -n $NS get deploy -l app.kubernetes.io/component=kafka-consumer -o jsonpath='{.items[0].metadata.name}')
[ -n "$CONS" ] || CONS=fraud-platform-kafka-consumer
CSPEC=$(kubectl -n $NS get deploy "$CONS" -o jsonpath='{.spec.replicas}')
CREADY=$(kubectl -n $NS get deploy "$CONS" -o jsonpath='{.status.readyReplicas}')
num "$CSPEC" && num "$CREADY" && [ "$CSPEC" = "1" ] && [ "$CSPEC" = "$CREADY" ] && ok "consumer 1/1 ($CONS)" || crit "A5 consumer spec=${CSPEC:-?} ready=${CREADY:-?}"
CGOUT=""
if [ -n "$KB" ]; then
  if CGOUT=$(kubectl -n $NS exec fraud-platform-kafka-0 -- "$KB/kafka-consumer-groups.sh" --bootstrap-server kafka:9092 --describe --group fraud-transaction-consumer); then echo "$CGOUT"; else crit "A5 consumer-group describe command failed (group missing or broker error)"; fi
  LAG=$(lagof "$CGOUT")
  if [ "$LAG" = "MALFORMED" ]; then crit "A5 lag output missing/malformed/incomplete (header or data rows missing) - NOT counted as zero"
  elif num "$LAG" && [ "$LAG" -eq 0 ]; then ok "consumer lag 0 (fraud-transaction-consumer)"
  else crit "A5 consumer lag=$LAG (acceptance requires 0)"; fi
fi

# ---------------- A6 worker / beat / redis ----------------
say "A6 worker, beat, redis"
if WLOG=$(kubectl -n $NS logs deploy/fraud-platform-worker --since=15m); then
  if printf '%s\n' "$WLOG" | grep -iE 'critical|traceback'; then crit "A6 worker logs show critical errors/tracebacks (last 15m)"; else ok "worker logs clean (15m window)"; fi
else crit "A6 worker log read failed"; fi
BEAT=$(kubectl -n $NS get deploy -l app.kubernetes.io/component=beat -o jsonpath='{.items[0].metadata.name}')
[ -n "$BEAT" ] || BEAT=fraud-platform-beat
BSPEC=$(kubectl -n $NS get deploy "$BEAT" -o jsonpath='{.spec.replicas}')
BREADY=$(kubectl -n $NS get deploy "$BEAT" -o jsonpath='{.status.readyReplicas}')
num "$BSPEC" && num "$BREADY" && [ "$BSPEC" = "1" ] && [ "$BSPEC" = "$BREADY" ] && ok "beat 1/1 ($BEAT)" || crit "A6 beat spec=${BSPEC:-?} ready=${BREADY:-?}"
RPOD=$(kubectl -n $NS get pod -l app.kubernetes.io/component=redis -o jsonpath='{.items[0].metadata.name}')
if [ -n "$RPOD" ] && PING=$(kubectl -n $NS exec "$RPOD" -- redis-cli ping) && [ "$PING" = "PONG" ]; then ok "redis PONG ($RPOD)"; else crit "A6 redis ping failed (pod=${RPOD:-none} out=${PING:-none})"; fi
if [ -n "$RPOD" ]; then
  QLEN=$(kubectl -n $NS exec "$RPOD" -- redis-cli llen fraud.transactions 2>/dev/null || true)
  echo "queue fraud.transactions length: ${QLEN:-unavailable}"
  num "$QLEN" && [ "$QLEN" -gt 0 ] && warn "redis queue not empty ($QLEN pending)"
fi

# ---------------- A7 PostgreSQL (read-only, sanitized) ----------------
say "A7 PostgreSQL connectivity, alembic, tables, baseline counts"
A7OUT=""
if A7OUT=$(kubectl -n $NS exec -i deploy/fraud-platform-api -- python - <<'PYEOF'
import os, re, sys, sqlalchemy
print("db:", re.sub(r"//[^@/]+@", "//***@", os.environ["FRAUD_DATABASE_URL"]))
e = sqlalchemy.create_engine(os.environ["FRAUD_DATABASE_URL"], connect_args={"connect_timeout": 10})
essential = ["alembic_version", "transactions", "model_predictions", "investigations", "decisions", "kafka_events"]
optional = ["checkpoints", "checkpoint_writes"]
missing = []
q = sqlalchemy.text
with e.connect() as c:
    ver = c.execute(q("SELECT version_num FROM alembic_version")).fetchall()
    print("alembic:", ver)
    if ver and str(ver[0][0]) != "0005_kafka_events":
        print("NOTE alembic head is", ver[0][0], "(recorded migration head: 0005_kafka_events)")
    for t in essential + optional:
        try:
            n = c.execute(q("SELECT count(*) FROM " + t)).scalar()
            print("BASE", t, n)
        except Exception as ex:
            missing.append(t)
            print("MISSING", t, str(ex)[:100])
sys.exit(1 if [t for t in missing if t in essential] else 0)
PYEOF
); then ok "DB reachable; alembic readable; essential tables present (empty allowed, missing is not)"; else crit "A7 DB gate failed - connectivity OR alembic read OR essential table missing (see MISSING lines)"; fi
printf '%s\n' "$A7OUT"

# ---------------- A8 Prometheus (drifted rev11 script NOT used) ----------------
say "A8 Prometheus health + scrape-target matrix"
PREADYPODS=$(kubectl -n $NS get deploy fraud-platform-prometheus -o jsonpath='{.status.readyReplicas}')
num "$PREADYPODS" && [ "$PREADYPODS" = "1" ] && ok "prometheus deployment 1/1" || crit "A8 prometheus ready=${PREADYPODS:-none}"
kubectl -n $NS port-forward deploy/fraud-platform-prometheus 19090:9090 >/tmp/u8-pf.log 2>&1 &
PF=$!
PFWAIT=0
until curl -s -o /dev/null --max-time 3 http://localhost:19090/-/ready; do PFWAIT=$((PFWAIT+2)); [ $PFWAIT -ge 30 ] && break; sleep 2; done
HREADY=$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 http://localhost:19090/-/ready)
HHEALTHY=$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 http://localhost:19090/-/healthy)
[ "$HREADY" = "200" ] && ok "prometheus /-/ready 200" || crit "A8 /-/ready code=$HREADY"
[ "$HHEALTHY" = "200" ] && ok "prometheus /-/healthy 200" || crit "A8 /-/healthy code=$HHEALTHY"
curl -s --max-time 15 'http://localhost:19090/api/v1/targets?state=active' -o /tmp/u8-targets.json
WEXP=$(kubectl -n $NS get deploy fraud-platform-worker -o jsonpath='{.status.readyReplicas}')
num "$WEXP" || WEXP=2
if python3 - "$WEXP" "$NREADY" <<'PYEOF'
import json, sys
exp_worker, exp_node_min = int(sys.argv[1]), int(sys.argv[2])
d = json.load(open("/tmp/u8-targets.json"))
ts = d["data"]["activeTargets"]
job = lambda t: t.get("labels", {}).get("job")
up = lambda pred: sum(1 for t in ts if pred(t) and t["health"] == "up")
print(len(ts), "active targets:")
for t in ts: print(" ", t["health"], job(t), t["scrapeUrl"])
checks = [
  ("fraud-workers :9808 count==ready", up(lambda t: job(t) == "fraud-workers") == exp_worker and exp_worker >= 1),
  ("fraud-api", up(lambda t: job(t) == "fraud-api") >= 1),
  ("redis-exporter :9121", up(lambda t: "redis-exporter:9121" in t["scrapeUrl"]) >= 1),
  ("postgres-exporter :9187", up(lambda t: "postgres-exporter:9187" in t["scrapeUrl"]) >= 1),
  ("kafka-exporter :9308", up(lambda t: "kafka-exporter:9308" in t["scrapeUrl"]) >= 1),
  ("kube-state-metrics :8080", up(lambda t: "kube-state-metrics:8080" in t["scrapeUrl"]) >= 1),
  ("node-exporters >=min", up(lambda t: job(t) == "node-exporters") >= exp_node_min),
  ("streaming targets :9810", up(lambda t: ":9810" in t["scrapeUrl"]) >= 1),
]
failed = [n for n, c in checks if not c]
print("TARGETS:", "PASS" if not failed else "FAIL " + ",".join(failed))
sys.exit(1 if failed else 0)
PYEOF
then ok "scrape-target matrix PASS (worker x$WEXP on :9808 UP, api/exporters/ksm/node-exporters UP)"; else crit "A8 scrape-target matrix FAILED (see TARGETS: line for exact failed checks)"; fi
kill $PF 2>/dev/null; PF=""

# ---------------- A9 Grafana current state (read-only record; PVC/dashboards untouched) ----------------
say "A9 Grafana current state (read-only record)"
kubectl -n $NS get pods -l app.kubernetes.io/component=grafana
kubectl -n $NS get pvc grafana-data
kubectl -n $NS logs deploy/fraud-platform-grafana --previous --tail=10 2>/dev/null || kubectl -n $NS logs deploy/fraud-platform-grafana --tail=10

# ---------------- 20K reference inventory (READ-ONLY; test NOT started; nothing modified) ----------------
say "20K orchestrator reference review (READ-ONLY - approval gate ahead)"
D_REPO="$HOME/fraud-kafka-u73-feature-build"
if [ -d "$D_REPO" ]; then
  for f in 04-u78-load-20k.sh u78-readiness-battery.sh; do
    p="$D_REPO/$f"
    if [ -f "$p" ]; then
      echo "--- $f: every Job-template and image reference ---"
      grep -nE 'kind: Job|image:|523109313332|620c1b90|962988651480|5ac6f5d6|dkr\.ecr|sha256' "$p" || echo "  (no matches)"
    else warn "$f not found in $D_REPO"; fi
  done
else warn "repo $D_REPO not found - report actual path on paste-back"; fi
echo "20K LOAD TEST NOT STARTED - explicit user approval required. No account or digest references were modified."

# ---------------- G1 Grafana B1 rev2 inspection (checksum-gated, fail-closed; complete transcript captured) ----------------
say "G1 Grafana B1 rev2 inspection - complete transcript captured; script STOPS after this"
B1="$HOME/grafana-b1-readonly-volume-inspection.sh"
G1BLOCK=0
[ -f "$B1" ] || databricks workspace export /Workspace/Users/dilipreddyk.platformengineer@gmail.com/u8-grafana-recovery/grafana-b1-readonly-volume-inspection.sh --file "$B1"
if [ -f "$B1" ]; then
  SHA=$(sha256sum "$B1" | awk '{print $1}')
  if [ "$SHA" != "0ca421df318416fce68faf68958b85c1b6580effe765d57fd6d343c5b22fb674" ]; then
    crit "G1 B1 checksum mismatch ($SHA) - NOT executed - G1 failed closed"; G1BLOCK=1
  else
    ok "B1 checksum verified (0ca421df...)"
    B1OUT=$( cd "$HOME" && bash "$B1" 2>&1 | tee "$HOME/u8-g1-b1-transcript-$TS.log" )
    B1RC=$?
    printf '%s\n' "$B1OUT"
    echo "complete B1 transcript: $HOME/u8-g1-b1-transcript-$TS.log (plus the script's own gg-b1-*.log)"
    if printf '%s\n' "$B1OUT" | grep -qi 'ANOMALY'; then
      crit "G1 B1 ANOMALY - nested data on Grafana volume - STOP for manual adjudication"; G1BLOCK=1
    elif printf '%s\n' "$B1OUT" | grep -qi 'CLEANUP FAILURE'; then
      crit "G1 B1 diagnostic pod cleanup not verified - adjudicate transcript"; G1BLOCK=1
    elif [ "$B1RC" -eq 0 ] && printf '%s\n' "$B1OUT" | grep -q 'COMPLETE'; then
      ok "G1 B1 inspection COMPLETE - volume contents reviewed in transcript, no data-safety blocker"
    else
      crit "G1 B1 inspection incomplete or result unclear (rc=$B1RC) - adjudicate transcript"; G1BLOCK=1
    fi
  fi
else
  crit "G1 B1 script unavailable (download failed) - G1 failed closed"; G1BLOCK=1
fi
# G2 (ownership correction) and G3 (restart + verification) are NOT automated anywhere in this
# execution: they require manual adjudication of the B1 transcript first. No ownership change is applied.

# ---------------- summary + STOP ----------------
say "U8 PHASE A + G1 SUMMARY (script stops here by design)"
echo "critical failures (${#CRIT[@]}):"
if [ ${#CRIT[@]} -gt 0 ]; then printf '  %s\n' "${CRIT[@]}"; else echo "  none"; fi
echo "warnings (${#WARN[@]}):"
if [ ${#WARN[@]} -gt 0 ]; then printf '  %s\n' "${WARN[@]}"; else echo "  none"; fi
echo "G1 outcome: $([ "$G1BLOCK" = "1" ] && echo BLOCKED-REVIEW-REQUIRED || echo CLEAN-PENDING-REVIEW)"
echo "evidence log: $LOG"
echo "complete B1 transcript: $HOME/u8-g1-b1-transcript-$TS.log"
ls -1 "$HOME"/gg-b1-grafana-transcript-*.log 2>/dev/null | tail -1
echo "##### PHASE C WITHHELD: the 10-transaction Job is a SEPARATE execution (u8-phasec-10txn.sh)"
echo "##### Run it only after the B1 evidence is reviewed and Grafana G2/G3 is adjudicated"
echo "##### PHASE A + G1 COMPLETE - paste full output or attach $LOG + B1 transcript for adjudication #####"
