#!/bin/bash
# Follow-up to run_matched.sh: Trino with only the PostgreSQL plugin, at the three smallest budgets, 3 reps.
set -u
cd "$(dirname "$0")"
OUT=$PWD/out; PY=~/rustrino-arm-bench/venv/bin/python
docker build -q -t trino-trimmed:479 -f Dockerfile.trino-trimmed . >> $OUT/log.txt 2>&1
dc() { docker compose -f compose.yml -f override.yml "$@"; }
printf 'services: {}\n' > override.yml
dc up -d postgres >/dev/null 2>&1
until [ "$(docker inspect -f '{{.State.Health.Status}}' matched-bench-postgres-1)" = healthy ]; do sleep 3; done
until docker exec matched-bench-postgres-1 psql -U postgres -d filesdb -tAc 'select count(*) from readings' 2>/dev/null | grep -q 1000000; do sleep 5; done
sleep 10
C=matched-bench-trino-1
for b in "1:512m" "0.5:256m" "0.25:128m"; do
  IFS=: read cpus mem <<< "$b"
  for rep in 1 2 3; do
    tag=trinotrim_${cpus}cpu_${mem}_r$rep
    printf 'services:\n  trino:\n    image: trino-trimmed:479\n    cpus: %s\n    mem_limit: %s\n    memswap_limit: %s\n' $cpus $mem $mem > override.yml
    t0=$(date +%s.%N); dc --profile trino up -d --force-recreate trino >/dev/null 2>&1; ok=0
    for i in $(seq 1 1800); do
      curl -sf localhost:8080/v1/info 2>/dev/null | grep -q '"starting":false' && { ok=1; break; }
      [ "$(docker inspect -f '{{.State.Running}}' $C 2>/dev/null)" = true ] || break
      sleep 0.5
    done
    st=$(echo "$(date +%s.%N) - $t0" | bc)
    if [ $ok = 0 ]; then
      echo "$tag NOSTART after ${st}s $(docker inspect -f 'oom={{.State.OOMKilled}} running={{.State.Running}} exit={{.State.ExitCode}}' $C)" >> $OUT/log.txt
      docker logs --tail 15 $C > $OUT/$tag.nostart.log 2>&1; dc --profile trino rm -sf trino >/dev/null 2>&1; continue
    fi
    PID=$(docker inspect -f '{{.State.Pid}}' $C); echo "$tag ready startup_s=$st" >> $OUT/log.txt
    sleep 120
    echo "$tag idle120 $(grep -E 'VmRSS|VmHWM' /proc/$PID/status 2>/dev/null | tr -s ' \t' ' ' | tr '\n' ' ')" >> $OUT/log.txt
    timeout 600 $PY bench2.py trino --out $OUT/$tag.json > $OUT/$tag.stdout 2>&1
    echo "$tag after $(docker inspect -f 'oom={{.State.OOMKilled}} running={{.State.Running}} exit={{.State.ExitCode}} restarts={{.RestartCount}}' $C)" >> $OUT/log.txt
    dc --profile trino rm -sf trino >/dev/null 2>&1
  done
done
dc --profile trino down >/dev/null 2>&1
echo TRIMDONE >> $OUT/log.txt
