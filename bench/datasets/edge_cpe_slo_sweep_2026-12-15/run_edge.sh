#!/bin/bash
# Edge-class CPE run of the aarch64 SLO sweep (same SQL, same phases, same SLO as
# ../aarch64_slo_sweep_2026-12-15/run_slo.sh), on a 4-core Cortex-A53 / 2 GB CPE with podman 3 + cgroup v2.
# Layout: host networking (the device has no CNI network and cannot pull the pod infra image);
# PostgreSQL on :55432, Rustrino on :15433/:18765, Trino on :18080 (device's :8080 is taken; the
# stock Trino config is the image's own config.properties with only the port changed); PostgreSQL pinned to cores 0-1 (384 MiB), the engine
# pinned to cores 2-3 with the CPU quota and memory limit of the budget; the load generator runs on
# the host, pinned to cores 0-1. A run is skipped (SKIPMEM) when MemAvailable on the device is below
# budget + 256 MiB, so the device's own services are never pushed into the host OOM killer.
set -u
cd "$(dirname "$0")"
OUT=$PWD/out; mkdir -p $OUT
P="sudo -n podman"
BUDGETS=${BUDGETS:-"0.25:128m 0.5:256m 1:512m 2:768m"}
ENGINES=${ENGINES:-"rustrino trino trinotuned"}
REPS=${REPS:-3}
export PYTHONPATH=$PWD/pylib
mib() { case $1 in *g) echo $(( ${1%g} * 1024 ));; *m) echo ${1%m};; esac; }

tuned_config() {  # identical to run_slo.sh
  local m heap qmem cpus_i tc wt
  m=$(mib $2); heap=$(( m * 60 / 100 )); qmem=$(( heap * 35 / 100 ))
  cpus_i=$(python3 -c "import math;print(max(1,math.ceil($1)))")
  tc=1; while [ $(( tc * 2 )) -le $cpus_i ]; do tc=$(( tc * 2 )); done
  wt=$(( cpus_i * 4 )); [ $wt -lt 4 ] && wt=4
  mkdir -p tuned
  cat > tuned/jvm.config <<EOF
-server
-Xms${heap}m
-Xmx${heap}m
-XX:+UseSerialGC
-XX:ReservedCodeCacheSize=64M
-XX:MaxDirectMemorySize=32M
-Xss512k
-XX:+ExitOnOutOfMemoryError
-XX:-OmitStackTraceInFastThrow
-Djdk.attach.allowAttachSelf=true
-Djdk.nio.maxCachedBufferSize=2000000
-Dfile.encoding=UTF-8
-XX:+EnableDynamicAgentLoading
EOF
  cat > tuned/config.properties <<EOF
coordinator=true
node-scheduler.include-coordinator=true
http-server.http.port=18080
discovery.uri=http://localhost:18080
query.max-memory=${qmem}MB
query.max-memory-per-node=${qmem}MB
memory.heap-headroom-per-node=$(( heap * 20 / 100 ))MB
task.concurrency=$tc
task.max-worker-threads=$wt
EOF
}

ready() {
  if [ "$1" = rustrino ]; then curl -sf 127.0.0.1:18765/healthz >/dev/null
  else curl -sf 127.0.0.1:18080/v1/info 2>/dev/null | grep -q '"starting":false'; fi
}
cgc() {  # cgroup-v2 counters of host pid $1 (5.4 kernel: no memory.peak)
  local d; d=/sys/fs/cgroup$(cut -d: -f3 /proc/$1/cgroup 2>/dev/null)
  echo "max=$(cat $d/memory.max 2>/dev/null) current=$(cat $d/memory.current 2>/dev/null) $(tr '\n' ' ' < $d/memory.events 2>/dev/null | tr ' ' '=' | sed 's/=\([a-z]\)/ \1/g')"
}

if ! $P container exists edge-pg; then
  $P run -d --name edge-pg --network host --cpuset-cpus 0-1 --memory 384m --memory-swap 384m \
    -e POSTGRES_PASSWORD=bench -e POSTGRES_DB=benchdb \
    -v $PWD/seed:/docker-entrypoint-initdb.d:ro,Z -v $PWD/engine_comparison/seed/csv:/csv:ro,Z \
    postgres:16-alpine -c port=55432 >/dev/null
fi
until $P exec edge-pg psql -p 55432 -U postgres -d filesdb -tAc 'select count(*) from readings' 2>/dev/null | grep -q 1000000; do sleep 10; done
until $P exec edge-pg psql -p 55432 -U postgres -d benchdb -tAc 'select count(*) from events' 2>/dev/null | grep -q 1000000; do sleep 10; done
echo "start $(date -u +%FT%TZ) device=$(hostname) budgets=[$BUDGETS] engines=[$ENGINES] reps=$REPS" >> $OUT/log.txt

for b in $BUDGETS; do
  IFS=: read cpus mem <<< "$b"
  for rep in $(seq 1 $REPS); do
    for eng in $ENGINES; do
      tag=${eng}_${cpus}cpu_${mem}_r$rep
      svc=$eng; [ $eng = trinotuned ] && svc=trino
      C=edge-$svc
      avail=$(awk '/MemAvailable/{print int($2/1024)}' /proc/meminfo)
      if [ $avail -lt $(( $(mib $mem) + 256 )) ]; then
        echo "$tag SKIPMEM avail=${avail}MiB" >> $OUT/log.txt; continue
      fi
      lim="--cpuset-cpus 2-3 --cpus $cpus --memory $mem --memory-swap $mem"
      t0=$(date +%s.%N)
      case $eng in
        rustrino) $P run -d --network host --name $C $lim -e RUSTRINO_HTTP_ADDR=127.0.0.1:18765 -e RUSTRINO_PG_ADDR=127.0.0.1:15433 \
            -e RUSTRINO_CONN_DIR=/etc/rustrino/connectors -e RUSTRINO_PG_PASSWORD=bench -e RUST_LOG=warn \
            -e MALLOC_CONF=background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:5000 \
            -v $PWD/rr_connectors:/etc/rustrino/connectors:ro,Z rustrino-arm-bench:0cde0d0 >/dev/null ;;
        trino) $P run -d --network host --name $C $lim -v $PWD/trino_catalog:/etc/trino/catalog:ro,Z -v $PWD/stock_config.properties:/etc/trino/config.properties:ro,Z trinodb/trino:479 >/dev/null ;;
        trinotuned) tuned_config $cpus $mem; cp tuned/jvm.config $OUT/$tag.jvm.config; cp tuned/config.properties $OUT/$tag.config.properties
            $P run -d --network host --name $C $lim -v $PWD/trino_catalog:/etc/trino/catalog:ro,Z \
              -v $PWD/tuned/jvm.config:/etc/trino/jvm.config:ro,Z -v $PWD/tuned/config.properties:/etc/trino/config.properties:ro,Z \
              trino-trimmed:479 >/dev/null ;;
      esac
      ok=0
      for i in $(seq 1 1800); do
        if ready $svc; then ok=1; break; fi
        [ "$($P inspect -f '{{.State.Running}}' $C 2>/dev/null)" = true ] || break
        sleep 0.5
      done
      st=$(echo "$(date +%s.%N) - $t0" | bc 2>/dev/null || python3 -c "import time;print(round(time.time()-$t0,2))")
      PID=$($P inspect -f '{{.State.Pid}}' $C 2>/dev/null)
      if [ $ok = 0 ]; then
        echo "$tag NOSTART after ${st}s $($P inspect -f 'oom={{.State.OOMKilled}} running={{.State.Running}} exit={{.State.ExitCode}}' $C 2>/dev/null) $([ -n "$PID" ] && [ "$PID" != 0 ] && cgc $PID)" >> $OUT/log.txt
        $P logs --tail 30 $C > $OUT/$tag.nostart.log 2>&1
        $P rm -f $C >/dev/null 2>&1
        continue
      fi
      echo "$tag ready startup_s=$st" >> $OUT/log.txt
      sleep 60
      echo "$tag idle60 $(grep -E 'VmRSS|VmHWM' /proc/$PID/status 2>/dev/null | tr -s ' \t' ' ' | tr '\n' ' ') $(cgc $PID)" >> $OUT/log.txt
      for ph in "1:15:45" "8:30:60" "16:15:45"; do
        IFS=: read cl wu du <<< "$ph"
        timeout 900 taskset -c 0-1 python3 bench_edge.py $svc --pid $PID --clients $cl --warmup $wu --duration $du --out $OUT/${tag}_c$cl.json > $OUT/${tag}_c$cl.stdout 2>&1
        echo "$tag c$cl $($P inspect -f 'oom={{.State.OOMKilled}} running={{.State.Running}} restarts={{.RestartCount}}' $C) $(cgc $PID)" >> $OUT/log.txt
        [ "$($P inspect -f '{{.State.Running}}' $C 2>/dev/null)" = true ] || break
        sleep 5
      done
      $P rm -f $C >/dev/null 2>&1
    done
  done
done
echo "EDGEDONE $(date -u +%FT%TZ)" >> $OUT/log.txt
