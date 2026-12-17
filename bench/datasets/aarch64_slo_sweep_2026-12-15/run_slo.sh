#!/bin/bash
# SLO sweep on aarch64 (round 2, after the 2026-12-14 Fable referee report).
# SLO: zero query errors, no unfinished query at the end of the window, and p99 < 10 s for every
# query type, at a given number of concurrent clients. Result per engine = smallest budget that
# meets the SLO at 1, 8 and 16 clients.
# Engines: rustrino (0cde0d0, release profile), trino (stock trinodb/trino:479, vendor jvm.config,
# heap = 80% of limit), trinotuned (postgresql+geospatial plugins only, SerialGC, explicit heap at
# 60% of the limit, small code cache, task concurrency sized to the CPU quota; see tuned_config()).
# Per budget x engine x rep (engines interleaved): fresh container; time to ready; VmRSS + cgroup
# usage after 60 s idle; then three load phases on the same container: 1 client (15 s warm-up,
# 45 s), 8 clients (30 s, 60 s), 16 clients (15 s, 45 s). cgroup-v1 counters (max_usage, failcnt,
# oom_kill) are recorded after idle and after each phase.
set -u
cd "$(dirname "$0")"
OUT=$PWD/out; mkdir -p $OUT
PY=~/rustrino-arm-bench/venv/bin/python
BUDGETS=${BUDGETS:-"0.25:128m 0.5:256m 1:512m 1:1g 2:2g 4:4g 8:8g"}
ENGINES=${ENGINES:-"rustrino trino trinotuned"}
REPS=${REPS:-3}
dc() { docker compose -f compose.yml -f override.yml "$@"; }
printf 'services: {}\n' > override.yml
docker build -q -t trino-trimmed:479 -f Dockerfile.trino-trimmed . >/dev/null
dc up -d postgres >/dev/null 2>&1
until [ "$(docker inspect -f '{{.State.Health.Status}}' matched-bench-postgres-1)" = healthy ]; do sleep 3; done
until docker exec matched-bench-postgres-1 psql -U postgres -d filesdb -tAc 'select count(*) from readings' 2>/dev/null | grep -q 1000000; do sleep 5; done
echo "start $(date -u +%FT%TZ) budgets=[$BUDGETS] engines=[$ENGINES] reps=$REPS" >> $OUT/log.txt

mib() { case $1 in *g) echo $(( ${1%g} * 1024 ));; *m) echo ${1%m};; esac; }

tuned_config() {  # $1 cpus $2 mem -> tuned/jvm.config + tuned/config.properties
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
http-server.http.port=8080
discovery.uri=http://localhost:8080
query.max-memory=${qmem}MB
query.max-memory-per-node=${qmem}MB
memory.heap-headroom-per-node=$(( heap * 20 / 100 ))MB
task.concurrency=$tc
task.max-worker-threads=$wt
EOF
}

ready() {
  if [ "$1" = rustrino ]; then curl -sf localhost:8765/healthz >/dev/null
  else curl -sf localhost:8080/v1/info 2>/dev/null | grep -q '"starting":false'; fi
}
cgc() {  # cgroup-v1 counters of container $1
  local id d; id=$(docker inspect -f '{{.Id}}' $1 2>/dev/null); d=/sys/fs/cgroup/memory/docker/$id
  echo "limit=$(cat $d/memory.limit_in_bytes 2>/dev/null) max_usage=$(cat $d/memory.max_usage_in_bytes 2>/dev/null) failcnt=$(cat $d/memory.failcnt 2>/dev/null) $(grep oom_kill $d/memory.oom_control 2>/dev/null | tr ' ' '=' | tr '\n' ' ')"
}

for b in $BUDGETS; do
  IFS=: read cpus mem <<< "$b"
  for rep in $(seq 1 $REPS); do
    for eng in $ENGINES; do
      tag=${eng}_${cpus}cpu_${mem}_r$rep
      svc=$eng; [ $eng = trinotuned ] && svc=trino
      C=matched-bench-$svc-1
      if [ $eng = trinotuned ]; then
        tuned_config $cpus $mem; cp tuned/jvm.config $OUT/$tag.jvm.config; cp tuned/config.properties $OUT/$tag.config.properties
        printf 'services:\n  trino:\n    image: trino-trimmed:479\n    cpus: %s\n    mem_limit: %s\n    memswap_limit: %s\n    volumes: ["./trino_catalog:/etc/trino/catalog:ro", "./tuned/jvm.config:/etc/trino/jvm.config:ro", "./tuned/config.properties:/etc/trino/config.properties:ro"]\n' $cpus $mem $mem > override.yml
      else
        printf 'services:\n  %s:\n    cpus: %s\n    mem_limit: %s\n    memswap_limit: %s\n' $svc $cpus $mem $mem > override.yml
      fi
      t0=$(date +%s.%N)
      dc --profile $svc up -d --force-recreate $svc >/dev/null 2>&1
      ok=0
      for i in $(seq 1 1800); do
        if ready $svc; then ok=1; break; fi
        [ "$(docker inspect -f '{{.State.Running}}' $C 2>/dev/null)" = true ] || break
        sleep 0.5
      done
      st=$(echo "$(date +%s.%N) - $t0" | bc)
      if [ $ok = 0 ]; then
        echo "$tag NOSTART after ${st}s $(docker inspect -f 'oom={{.State.OOMKilled}} running={{.State.Running}} exit={{.State.ExitCode}}' $C 2>/dev/null) $(cgc $C)" >> $OUT/log.txt
        docker logs --tail 30 $C > $OUT/$tag.nostart.log 2>&1
        dc --profile $svc rm -sf $svc >/dev/null 2>&1
        continue
      fi
      PID=$(docker inspect -f '{{.State.Pid}}' $C)
      echo "$tag ready startup_s=$st" >> $OUT/log.txt
      sleep 60
      echo "$tag idle60 $(grep -E 'VmRSS|VmHWM' /proc/$PID/status 2>/dev/null | tr -s ' \t' ' ' | tr '\n' ' ') $(cgc $C)" >> $OUT/log.txt
      for ph in "1:15:45" "8:30:60" "16:15:45"; do
        IFS=: read cl wu du <<< "$ph"
        timeout 900 $PY bench3.py $svc --clients $cl --warmup $wu --duration $du --out $OUT/${tag}_c$cl.json > $OUT/${tag}_c$cl.stdout 2>&1
        echo "$tag c$cl $(docker inspect -f 'oom={{.State.OOMKilled}} running={{.State.Running}} restarts={{.RestartCount}}' $C) $(cgc $C)" >> $OUT/log.txt
        [ "$(docker inspect -f '{{.State.Running}}' $C 2>/dev/null)" = true ] || break
        sleep 5
      done
      dc --profile $svc rm -sf $svc >/dev/null 2>&1
    done
  done
done
dc --profile rustrino --profile trino down >/dev/null 2>&1
echo SLODONE >> $OUT/log.txt
