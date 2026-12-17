#!/bin/bash
# Plans and pushdown evidence for q1-q4 on both engines (2 CPU / 4 GiB, no load):
# EXPLAIN text from each engine, plus the SQL each engine actually sends to PostgreSQL
# (postgres log_statement=all, delimited by marker statements).
set -u
cd "$(dirname "$0")"
OUT=$PWD/out/explain; mkdir -p $OUT
PY=~/rustrino-arm-bench/venv/bin/python
dc() { docker compose -f compose.yml -f override.yml "$@"; }
PG=matched-bench-postgres-1
psqlc() { docker exec $PG psql -U postgres -d benchdb -tAc "$1" >/dev/null; }
psqlc "ALTER SYSTEM SET log_statement='all'"; psqlc "SELECT pg_reload_conf()"
for eng in rustrino trino; do
  printf 'services:\n  %s:\n    cpus: 2\n    mem_limit: 4g\n    memswap_limit: 4g\n' $eng > override.yml
  dc --profile $eng up -d --force-recreate $eng >/dev/null 2>&1
  for i in $(seq 1 300); do
    if [ $eng = rustrino ]; then curl -sf localhost:8765/healthz >/dev/null && break
    else curl -sf localhost:8080/v1/info 2>/dev/null | grep -q '"starting":false' && break; fi
    sleep 1
  done
  sleep 5
  $PY - $eng $OUT <<'EOF'
import sys, importlib.util, time, subprocess
eng, out = sys.argv[1], sys.argv[2]
spec = importlib.util.spec_from_file_location("b", "bench3.py"); b = importlib.util.module_from_spec(spec); spec.loader.exec_module(b)
c = b.connect(eng)
def pgmark(s):
    subprocess.run(["docker","exec","matched-bench-postgres-1","psql","-U","postgres","-d","benchdb","-tAc",f"SELECT 'MARK {s}'"],capture_output=True)
for qn, sql in b.QUERIES.items():
    ex = "EXPLAIN " + sql if eng == "rustrino" else "EXPLAIN (TYPE DISTRIBUTED) " + sql
    rows = b.run(c, ex)
    with open(f"{out}/{eng}_{qn}.plan.txt", "w") as f:
        for r in rows:
            f.write("\t".join(str(x) for x in r) + "\n")
    pgmark(f"{eng} {qn} begin"); b.run(c, sql); time.sleep(1); pgmark(f"{eng} {qn} end")
EOF
  dc --profile $eng rm -sf $eng >/dev/null 2>&1
done
docker logs $PG 2>&1 | grep -E "statement:|MARK" | grep -v "pg_reload_conf\|ALTER SYSTEM" > $OUT/postgres_statements.log
psqlc "ALTER SYSTEM RESET log_statement"; psqlc "SELECT pg_reload_conf()"
echo EXPLAINDONE >> $OUT/done.txt
