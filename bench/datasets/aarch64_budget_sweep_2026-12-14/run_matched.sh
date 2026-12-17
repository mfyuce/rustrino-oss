#!/bin/bash
# Matched-budget sweep on aarch64 (Neoverse-N1): Rustrino (source 0cde0d0, built here) and
# Trino 479 (official arm64 image, vendor jvm.config: heap = 80% of the container limit).
# Same two PostgreSQL catalogs, same SQL, same cgroup budget per run (docker cpus + mem_limit,
# swap off). Per budget x 3 reps x engine (interleaved): fresh container; startup time to ready;
# VmRSS/VmHWM 120 s after ready; bench2.py (8 clients, 30 s warm-up, 60 s). The first rep at the
# largest budget records a 10 min idle timeline instead of the 120 s wait.
set -u
cd "$(dirname "$0")"
OUT=$PWD/out; mkdir -p $OUT
PY=~/rustrino-arm-bench/venv/bin/python
dc() { docker compose -f compose.yml -f override.yml "$@"; }
printf 'services: {}\n' > override.yml
dc up -d postgres >/dev/null 2>&1
until [ "$(docker inspect -f '{{.State.Health.Status}}' matched-bench-postgres-1)" = healthy ]; do sleep 3; done
until docker exec matched-bench-postgres-1 psql -U postgres -d filesdb -tAc 'select count(*) from readings' 2>/dev/null | grep -q 1000000; do sleep 5; done
echo "postgres seeded $(date -u +%FT%TZ)" >> $OUT/log.txt

ready() {  # $1 engine
  if [ "$1" = rustrino ]; then curl -sf localhost:8765/healthz >/dev/null
  else curl -sf localhost:8080/v1/info 2>/dev/null | grep -q '"starting":false'; fi
}

for b in "2:4g" "2:2g" "1:1g" "1:512m" "0.5:256m" "0.25:128m"; do
  IFS=: read cpus mem <<< "$b"
  for rep in 1 2 3; do
    for eng in rustrino trino; do
      tag=${eng}_${cpus}cpu_${mem}_r$rep
      C=matched-bench-$eng-1
      printf 'services:\n  %s:\n    cpus: %s\n    mem_limit: %s\n    memswap_limit: %s\n' $eng $cpus $mem $mem > override.yml
      t0=$(date +%s.%N)
      dc --profile $eng up -d --force-recreate $eng >/dev/null 2>&1
      ok=0
      for i in $(seq 1 1800); do
        if ready $eng; then ok=1; break; fi
        [ "$(docker inspect -f '{{.State.Running}}' $C 2>/dev/null)" = true ] || break
        sleep 0.5
      done
      st=$(echo "$(date +%s.%N) - $t0" | bc)
      state=$(docker inspect -f 'oom={{.State.OOMKilled}} running={{.State.Running}} exit={{.State.ExitCode}}' $C 2>/dev/null)
      if [ $ok = 0 ]; then
        echo "$tag NOSTART after ${st}s $state" >> $OUT/log.txt
        docker logs --tail 15 $C > $OUT/$tag.nostart.log 2>&1
        dc --profile $eng rm -sf $eng >/dev/null 2>&1
        continue
      fi
      PID=$(docker inspect -f '{{.State.Pid}}' $C)
      echo "$tag ready startup_s=$st" >> $OUT/log.txt
      if [ $b = "2:4g" ] && [ $rep = 1 ]; then
        for t in $(seq 0 30 600); do
          echo "$tag t=$t $(grep -E 'VmRSS|VmHWM' /proc/$PID/status 2>/dev/null | tr -s ' \t' ' ' | tr '\n' ' ')" >> $OUT/idle_timeline.txt
          sleep 30
        done
      else
        sleep 120
      fi
      echo "$tag idle120 $(grep -E 'VmRSS|VmHWM' /proc/$PID/status 2>/dev/null | tr -s ' \t' ' ' | tr '\n' ' ')" >> $OUT/log.txt
      timeout 600 $PY bench2.py $eng --out $OUT/$tag.json > $OUT/$tag.stdout 2>&1
      echo "$tag after $(docker inspect -f 'oom={{.State.OOMKilled}} running={{.State.Running}} exit={{.State.ExitCode}} restarts={{.RestartCount}}' $C)" >> $OUT/log.txt
      dc --profile $eng rm -sf $eng >/dev/null 2>&1
    done
  done
done
dc --profile rustrino --profile trino down >/dev/null 2>&1
lscpu > $OUT/lscpu.txt
for i in rustrino-arm-bench:0cde0d0 trinodb/trino:479; do echo "$i $(docker image inspect $i -f '{{.Architecture}} {{.Size}}')"; done > $OUT/images.txt
echo DONE >> $OUT/log.txt
