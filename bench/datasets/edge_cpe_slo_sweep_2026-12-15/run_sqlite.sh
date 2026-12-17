#!/bin/bash
# Rustrino-only SQLite variant on the edge CPE: no database server; the same rows (make_sqlite.py)
# in two SQLite files mounted read-only, the same four queries (schema main), the same budgets,
# phases and SLO as run_edge.sh. Trino has no bundled SQLite connector, so there is no Trino arm.
set -u
cd "$(dirname "$0")"
OUT=$PWD/out_sqlite; mkdir -p $OUT
P="sudo -n podman"
BUDGETS=${BUDGETS:-"0.25:128m 0.5:256m 1:512m 2:768m"}
REPS=${REPS:-3}
export PYTHONPATH=$PWD/pylib
cgc() { local d; d=/sys/fs/cgroup$(cut -d: -f3 /proc/$1/cgroup 2>/dev/null)
  echo "max=$(cat $d/memory.max 2>/dev/null) current=$(cat $d/memory.current 2>/dev/null) $(tr '\n' ' ' < $d/memory.events 2>/dev/null | tr ' ' '=' | sed 's/=\([a-z]\)/ \1/g')"; }
echo "start $(date -u +%FT%TZ) device=$(hostname) budgets=[$BUDGETS] reps=$REPS" >> $OUT/log.txt
for b in $BUDGETS; do
  IFS=: read cpus mem <<< "$b"
  for rep in $(seq 1 $REPS); do
    tag=rustrino_sqlite_${cpus}cpu_${mem}_r$rep; C=edge-rustrino
    t0=$(date +%s.%N)
    $P run -d --network host --name $C --cpuset-cpus 2-3 --cpus $cpus --memory $mem --memory-swap $mem \
      -e RUSTRINO_HTTP_ADDR=127.0.0.1:18765 -e RUSTRINO_PG_ADDR=127.0.0.1:15433 \
      -e RUSTRINO_CONN_DIR=/etc/rustrino/connectors -e RUSTRINO_PG_PASSWORD=bench -e RUST_LOG=warn \
      -e MALLOC_CONF=background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:5000 \
      -v $PWD/rr_connectors_sqlite:/etc/rustrino/connectors:ro,Z -v $PWD/sqlite:/data:Z rustrino-arm-bench:0cde0d0 >/dev/null
    ok=0
    for i in $(seq 1 600); do curl -sf 127.0.0.1:18765/healthz >/dev/null && { ok=1; break; }; sleep 0.5; done
    st=$(python3 -c "import time;print(round(time.time()-$t0,2))")
    PID=$($P inspect -f '{{.State.Pid}}' $C)
    if [ $ok = 0 ]; then echo "$tag NOSTART after ${st}s"; $P logs --tail 30 $C > $OUT/$tag.nostart.log 2>&1; $P rm -f $C >/dev/null; continue; fi >> $OUT/log.txt
    echo "$tag ready startup_s=$st" >> $OUT/log.txt
    sleep 60
    echo "$tag idle60 $(grep -E 'VmRSS|VmHWM' /proc/$PID/status | tr -s ' \t' ' ' | tr '\n' ' ') $(cgc $PID)" >> $OUT/log.txt
    for ph in "1:15:45" "8:30:60" "16:15:45"; do
      IFS=: read cl wu du <<< "$ph"
      timeout 900 taskset -c 0-1 python3 bench_edge.py rustrino --set sqlite --pid $PID --clients $cl --warmup $wu --duration $du --out $OUT/${tag}_c$cl.json > $OUT/${tag}_c$cl.stdout 2>&1
      echo "$tag c$cl $($P inspect -f 'oom={{.State.OOMKilled}} running={{.State.Running}}' $C) $(cgc $PID)" >> $OUT/log.txt
      [ "$($P inspect -f '{{.State.Running}}' $C 2>/dev/null)" = true ] || break
      sleep 5
    done
    $P rm -f $C >/dev/null 2>&1
  done
done
echo "SQLITEDONE $(date -u +%FT%TZ)" >> $OUT/log.txt
