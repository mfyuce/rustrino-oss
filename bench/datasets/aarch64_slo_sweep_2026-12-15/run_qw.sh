#!/bin/bash
# W4: mixed-source SLO sweep on aarch64, Rustrino only (Trino has no Quickwit connector).
# Same budgets, phases and SLO as run_slo.sh; query set QUERIES_QW of bench3.py:
#   q1 PostgreSQL filter, q5 Quickwit catalog group-by, q6 Quickwit TVF count, q7 Quickwit x PostgreSQL join.
# Sources (PostgreSQL with the 1M-row tables, Quickwit with a synthetic 1M-document index from
# seed_qw.py) run unconstrained beside the engine, as in run_slo.sh; only the engine is budgeted.
# The Quickwit catalog discovers its schema at startup, which is why this set is measured separately.
set -u
cd "$(dirname "$0")"
OUT=$PWD/out_qw; mkdir -p $OUT
PY=~/rustrino-arm-bench/venv/bin/python
BUDGETS=${BUDGETS:-"0.25:128m 0.5:256m 1:512m 1:1g 2:2g 4:4g 8:8g"}
REPS=${REPS:-3}
dc() { docker compose -f compose.yml -f override.yml "$@"; }
printf 'services: {}\n' > override.yml
dc up -d postgres >/dev/null 2>&1
dc --profile qw up -d quickwit >/dev/null 2>&1
until [ "$(docker inspect -f '{{.State.Health.Status}}' matched-bench-postgres-1)" = healthy ]; do sleep 3; done
until docker exec matched-bench-postgres-1 psql -U postgres -d filesdb -tAc 'select count(*) from readings' 2>/dev/null | grep -q 1000000; do sleep 5; done
until curl -sf localhost:7280/health/readyz >/dev/null; do sleep 2; done
n=$(curl -s localhost:7280/api/v1/logs/search?query=*\&max_hits=0 | $PY -c 'import json,sys;print(json.load(sys.stdin).get("num_hits",0))' 2>/dev/null)
if [ "${n:-0}" != 1000000 ]; then $PY seed_qw.py 1000000 > $OUT/seed_qw.log 2>&1; fi
until [ "$(curl -s localhost:7280/api/v1/logs/search?query=*\&max_hits=0 | $PY -c 'import json,sys;print(json.load(sys.stdin).get("num_hits",0))' 2>/dev/null)" = 1000000 ]; do sleep 5; done
echo "start $(date -u +%FT%TZ) budgets=[$BUDGETS] reps=$REPS set=qw" >> $OUT/log.txt

cgc() {  # cgroup-v1 counters of container $1
  local id d; id=$(docker inspect -f '{{.Id}}' $1 2>/dev/null); d=/sys/fs/cgroup/memory/docker/$id
  echo "limit=$(cat $d/memory.limit_in_bytes 2>/dev/null) max_usage=$(cat $d/memory.max_usage_in_bytes 2>/dev/null) failcnt=$(cat $d/memory.failcnt 2>/dev/null) $(grep oom_kill $d/memory.oom_control 2>/dev/null | tr ' ' '=' | tr '\n' ' ')"
}
C=matched-bench-rustrino-1
for b in $BUDGETS; do
  IFS=: read cpus mem <<< "$b"
  for rep in $(seq 1 $REPS); do
    tag=rustrinoqw_${cpus}cpu_${mem}_r$rep
    printf 'services:\n  rustrino:\n    cpus: %s\n    mem_limit: %s\n    memswap_limit: %s\n    volumes: ["./rr_connectors_qw:/etc/rustrino/connectors:ro"]\n' $cpus $mem $mem > override.yml
    t0=$(date +%s.%N)
    dc --profile rustrino up -d --force-recreate rustrino >/dev/null 2>&1
    ok=0
    for i in $(seq 1 600); do
      if curl -sf localhost:8765/healthz >/dev/null; then ok=1; break; fi
      [ "$(docker inspect -f '{{.State.Running}}' $C 2>/dev/null)" = true ] || break
      sleep 0.5
    done
    st=$(echo "$(date +%s.%N) - $t0" | bc)
    if [ $ok = 0 ]; then
      echo "$tag NOSTART after ${st}s $(docker inspect -f 'oom={{.State.OOMKilled}} running={{.State.Running}} exit={{.State.ExitCode}}' $C 2>/dev/null) $(cgc $C)" >> $OUT/log.txt
      docker logs --tail 30 $C > $OUT/$tag.nostart.log 2>&1
      dc --profile rustrino rm -sf rustrino >/dev/null 2>&1
      continue
    fi
    PID=$(docker inspect -f '{{.State.Pid}}' $C)
    echo "$tag ready startup_s=$st" >> $OUT/log.txt
    sleep 60
    echo "$tag idle60 $(grep -E 'VmRSS|VmHWM' /proc/$PID/status 2>/dev/null | tr -s ' \t' ' ' | tr '\n' ' ') $(cgc $C)" >> $OUT/log.txt
    for ph in "1:15:45" "8:30:60" "16:15:45"; do
      IFS=: read cl wu du <<< "$ph"
      timeout 900 $PY bench3.py rustrino --set qw --clients $cl --warmup $wu --duration $du --out $OUT/${tag}_c$cl.json > $OUT/${tag}_c$cl.stdout 2>&1
      echo "$tag c$cl $(docker inspect -f 'oom={{.State.OOMKilled}} running={{.State.Running}} restarts={{.RestartCount}}' $C) $(cgc $C)" >> $OUT/log.txt
      [ "$(docker inspect -f '{{.State.Running}}' $C 2>/dev/null)" = true ] || break
      sleep 5
    done
    dc --profile rustrino rm -sf rustrino >/dev/null 2>&1
  done
done
dc --profile rustrino --profile qw down >/dev/null 2>&1
echo QWDONE >> $OUT/log.txt
