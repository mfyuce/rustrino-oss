#!/bin/bash
# Two containers of the same W7 image (pushdown off :5433, on :5434) against PostgreSQL, then SQLite.
# Needs matched-bench-postgres-1 running. Run in ~/rustrino-arm-bench/w7.
cd "$(dirname "$0")"; PY=../venv/bin/python; NET=matched-bench_default
[ -f sqlite/pg.db ] || { $PY make_sqlite.py ../engine_comparison/seed/csv sqlite; chmod -R a+rwX sqlite; }
PGIP=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' matched-bench-postgres-1)
for src in pg sqlite; do
  echo "=== $src"
  conn=$PWD/rr_connectors; [ $src = sqlite ] && conn=$PWD/rr_connectors_sqlite
  docker rm -f w7-off w7-on >/dev/null 2>&1
  for m in "off 0 5433 8765" "on 1 5434 8766"; do set -- $m
    docker run -d --name w7-$1 --network $NET -e RUSTRINO_FEDERATION=$2 -e RUSTRINO_PG_PASSWORD=bench -e RUST_LOG=warn \
      -p 127.0.0.1:$3:5433 -p 127.0.0.1:$4:8765 -v $conn:/etc/rustrino/connectors:ro -v $PWD/sqlite:/data rustrino-arm-bench:w7 >/dev/null
    until curl -sf 127.0.0.1:$4/healthz >/dev/null; do sleep 0.5; done
  done
  sleep 3; $PY w7_correct.py $src $PGIP
  for c in w7-off w7-on; do docker logs $c 2>&1 | grep -iE "error|panic" | tail -3 | cut -c1-250; done
done
docker rm -f w7-off w7-on >/dev/null
