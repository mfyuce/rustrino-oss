#!/usr/bin/env python3
"""Matched-budget bench: identical SQL on Rustrino (pgwire :5433) and Trino (HTTP :8080).

Usage: bench2.py <rustrino|trino> --out FILE [--clients 8] [--duration 60] [--warmup 30]
Every query is first run once and its rows are printed (correctness probe); then N clients
round-robin the four queries. Latency = wall time incl. full result fetch. The engine
container's VmRSS is sampled at 2 Hz from /proc (host PID). Errors are counted, not hidden.
"""
import argparse, json, statistics, subprocess, threading, time

QUERIES = {
    "q1_pg_filter": "SELECT count(event_id) AS n FROM pg.public.events WHERE severity = 'error'",
    "q2_pg_group": "SELECT severity, count(event_id) AS n FROM pg.public.events GROUP BY severity ORDER BY n DESC",
    "q3_src2_group": "SELECT metric, avg(value) AS v, count(device_id) AS n FROM data.public.readings GROUP BY metric ORDER BY n DESC",
    "q4_fed_join": ("SELECT d.region, count(e.event_id) AS n FROM pg.public.events e "
                    "JOIN data.public.devices d ON e.device_id = d.device_id "
                    "WHERE e.severity <> 'info' GROUP BY d.region ORDER BY n DESC"),
}
CONTAINER = {"rustrino": "matched-bench-rustrino-1", "trino": "matched-bench-trino-1"}


def connect(engine):
    if engine == "rustrino":
        import psycopg2
        c = psycopg2.connect(host="localhost", port=5433, user="postgres", password="bench",
                             dbname="benchdb", connect_timeout=10)
        c.autocommit = True
        return c
    import trino
    return trino.dbapi.connect(host="localhost", port=8080, user="bench", request_timeout=120)


def run(conn, sql):
    cur = conn.cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    cur.close()
    return rows


def vmrss_kb(pid):
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
    except OSError:
        return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("engine", choices=list(CONTAINER))
    ap.add_argument("--out", required=True)
    ap.add_argument("--clients", type=int, default=8)
    ap.add_argument("--duration", type=int, default=60)
    ap.add_argument("--warmup", type=int, default=30)
    a = ap.parse_args()
    pid = int(subprocess.check_output(["docker", "inspect", "-f", "{{.State.Pid}}",
                                       CONTAINER[a.engine]]).strip())
    summary = {"engine": a.engine, "clients": a.clients, "duration_s": a.duration,
               "warmup_s": a.warmup, "pre_probe_rss_kb": vmrss_kb(pid), "probe": {}, "queries": {}}
    try:
        p = connect(a.engine)
        for qn, sql in QUERIES.items():
            summary["probe"][qn] = [list(map(lambda x: round(x, 4) if isinstance(x, float) else x, r))
                                    for r in run(p, sql)]
        p.close()
    except Exception as e:
        summary["probe_error"] = repr(e)[:300]
    samples, lat, stop, rec = [], {q: [] for q in QUERIES}, threading.Event(), threading.Event()

    def sampler():
        while not stop.is_set():
            v = vmrss_kb(pid)
            samples.append((rec.is_set(), v))
            time.sleep(0.5)

    def worker(w):
        conn = None
        names, i = list(QUERIES), w
        while not stop.is_set():
            qn = names[i % len(names)]
            t0 = time.perf_counter()
            try:
                if conn is None:
                    conn = connect(a.engine)
                run(conn, QUERIES[qn])
                if rec.is_set():
                    lat[qn].append((time.perf_counter() - t0) * 1000)
            except Exception:
                if rec.is_set():
                    lat[qn].append(-1.0)
                try:
                    conn and conn.close()
                except Exception:
                    pass
                conn = None
                time.sleep(0.5)
            i += 1

    ts = [threading.Thread(target=sampler, daemon=True)]
    ts += [threading.Thread(target=worker, args=(w,), daemon=True) for w in range(a.clients)]
    for t in ts:
        t.start()
    time.sleep(a.warmup)
    rec.set()
    time.sleep(a.duration)
    stop.set()
    for t in ts[1:]:
        t.join(timeout=15)
    load = [v for r, v in samples if r and v]
    summary["load_rss_kb"] = {"peak": max(load), "mean": round(statistics.mean(load))} if load else None
    summary["process_gone_during_load"] = any(r and v is None for r, v in samples)
    for qn, vals in lat.items():
        ok = sorted(v for v in vals if v >= 0)
        d = {"n": len(ok), "errors": len(vals) - len(ok)}
        if ok:
            d.update(p50_ms=round(ok[len(ok) // 2], 1),
                     p99_ms=round(ok[min(len(ok) - 1, int(len(ok) * 0.99))], 1),
                     mean_ms=round(statistics.mean(ok), 1))
        summary["queries"][qn] = d
    with open(a.out, "w") as f:
        json.dump(summary, f, indent=2)
    print(json.dumps({k: summary[k] for k in ("engine", "load_rss_kb", "queries")}))


if __name__ == "__main__":
    main()
