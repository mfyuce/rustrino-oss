#!/usr/bin/env python3
"""W7 correctness + single-query timing: the same SQL on the source directly, on Rustrino with
pushdown off and with pushdown on (same image, RUSTRINO_FEDERATION). Usage: w7_correct.py pg|sqlite"""
import decimal, json, sqlite3, statistics, sys, time
import psycopg2
SRC = sys.argv[1]
OFF, ON = 5433, 5434
S = "public" if SRC == "pg" else "main"
E, R, D = f"pg.{S}.events", f"data.{S}.readings", f"data.{S}.devices"
Q = {  # name: (sql, catalog that can answer it alone or None)
 "q1_filter": (f"SELECT count(event_id) AS n FROM {E} WHERE severity='error'", "pg"),
 "q2_group": (f"SELECT severity, count(event_id) AS n FROM {E} GROUP BY severity ORDER BY n DESC", "pg"),
 "q3_group": (f"SELECT metric, avg(value) AS v, count(device_id) AS n FROM {R} GROUP BY metric ORDER BY n DESC, metric", "data"),
 "q4_fed": (f"SELECT d.region, count(e.event_id) AS n FROM {E} e JOIN {D} d ON e.device_id=d.device_id WHERE e.severity<>'info' GROUP BY d.region ORDER BY n DESC, d.region", None),
 "join_same_src": (f"SELECT d.region, r.metric, avg(r.value) AS v, count(r.device_id) AS n FROM {R} r JOIN {D} d ON r.device_id=d.device_id GROUP BY d.region, r.metric ORDER BY 1,2", "data"),
 "having": (f"SELECT device_id, count(event_id) AS n FROM {E} WHERE severity='error' GROUP BY device_id HAVING count(event_id)>4 ORDER BY device_id LIMIT 50", "pg"),
 "distinct": (f"SELECT count(DISTINCT device_id) AS n FROM {E}", "pg"),
 "minmax": (f"SELECT min(value), max(value), sum(value) FROM {E}", "pg"),
 "case": (f"SELECT CASE WHEN value>50 THEN 'hi' ELSE 'lo' END AS b, count(event_id) FROM {E} GROUP BY 1 ORDER BY 1", "pg"),
 "like": (f"SELECT count(event_id) FROM {E} WHERE severity LIKE 'W%'", "pg"),
 "int_div": (f"SELECT device_id/7 AS k, count(event_id) FROM {E} GROUP BY 1 ORDER BY 1 LIMIT 20", "pg"),
 "cast_round": (f"SELECT CAST(value AS INT) AS k, count(event_id) FROM {E} GROUP BY 1 ORDER BY 1 LIMIT 20", "pg"),
 "empty_agg": (f"SELECT sum(value), count(event_id) FROM {E} WHERE severity='none'", "pg"),
 "nulls": (f"SELECT NULLIF(severity,'info') AS s, count(event_id) FROM {E} GROUP BY 1 ORDER BY 1", "pg"),
 "div_zero": (f"SELECT sum(device_id/(device_id-device_id)) FROM {E}", "pg"),
}
def norm(rows):
    out = []
    for r in rows:
        out.append([float(f"{float(v):.9g}") if isinstance(v, (int, float, decimal.Decimal)) and not isinstance(v, bool) else v for v in r])
    return out
def run(cur, sql, n=5):
    t = []
    try:
        for _ in range(n):
            a = time.time(); cur.execute(sql); rows = cur.fetchall(); t.append((time.time() - a) * 1000)
        return norm(rows), round(statistics.median(t), 1)
    except Exception as ex:
        return "ERR " + str(ex).strip()[:160], None
def direct(cat):
    if SRC == "pg":
        c = psycopg2.connect(host=sys.argv[2], user="postgres", password="bench", dbname={"pg": "benchdb", "data": "filesdb"}[cat])
        c.autocommit = True
        return c.cursor()
    return sqlite3.connect(f"sqlite/{cat}.db").cursor()
def rr(port):
    c = psycopg2.connect(host="127.0.0.1", port=port, user="x", dbname="x"); c.autocommit = True; return c.cursor()
off, on, dirs = rr(OFF), rr(ON), {c: direct(c) for c in ("pg", "data")}
res = {}
for name, (sql, cat) in Q.items():
    a, ta = run(off, sql); b, tb = run(on, sql); d, td = (None, None)
    if cat: d, td = run(dirs[cat], sql.replace(f"{cat}.{S}.", "" if SRC == "sqlite" else f"{S}."))
    res[name] = dict(sql=sql, off=a, on=b, direct=d, ms_off=ta, ms_on=tb, ms_direct=td, on_eq_off=a == b, on_eq_direct=(b == d) if cat else None)
    print(f"{name:14s} on==off {str(a==b):5s} on==direct {str(res[name]['on_eq_direct']):5s} ms off/on/direct {ta}/{tb}/{td}")
    if a != b or (cat and b != d):
        for k, v in (("off", a), ("on", b), ("direct", d)): print("     ", k, str(v)[:170])
for n in ("q1_filter", "q2_group", "q3_group", "q4_fed"):
    on.execute("EXPLAIN " + Q[n][0]); p = on.fetchall(); res[n]["explain_on"] = [list(map(str, x)) for x in p]
    print("--", n, str(p[-1][-1])[:900])
json.dump(res, open(f"w7_correct_{SRC}.json", "w"), indent=1)
