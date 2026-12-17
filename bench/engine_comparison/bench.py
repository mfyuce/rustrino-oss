#!/usr/bin/env python3
"""Under-load bench for the common PG+CSV federation workload.

Usage: bench.py <engine> [--clients N] [--duration S] [--warmup S]
Engines: rustrino (pgwire :5433), spice (HTTP :8090), roapi (pgwire :5434).
Measures per-query wall latency (full result fetch) and samples the engine
container's VmRSS from /proc while the load runs. Writes JSON to results/.
"""
import argparse, json, os, statistics, subprocess, sys, threading, time

QUERIES = {
    "rustrino": {
        "q1_pg_filter": "SELECT count(event_id) AS n FROM pg.public.events WHERE severity = 'error'",
        "q2_pg_group": "SELECT severity, count(event_id) AS n FROM pg.public.events GROUP BY severity ORDER BY n DESC",
        "q3_csv_group": "SELECT metric, avg(value) AS v, count(device_id) AS n FROM data.public.readings GROUP BY metric ORDER BY n DESC",
        "q4_fed_join": ("SELECT d.region, count(e.event_id) AS n FROM pg.public.events e "
                         "JOIN data.public.devices d ON e.device_id = d.device_id "
                         "WHERE e.severity <> 'info' GROUP BY d.region ORDER BY n DESC"),
    },
    "spice": {
        "q1_pg_filter": "SELECT count(event_id) AS n FROM events WHERE severity = 'error'",
        "q2_pg_group": "SELECT severity, count(event_id) AS n FROM events GROUP BY severity ORDER BY n DESC",
        "q3_csv_group": "SELECT metric, avg(value) AS v, count(device_id) AS n FROM readings GROUP BY metric ORDER BY n DESC",
        "q4_fed_join": ("SELECT d.region, count(e.event_id) AS n FROM events e "
                         "JOIN devices d ON e.device_id = d.device_id "
                         "WHERE e.severity <> 'info' GROUP BY d.region ORDER BY n DESC"),
    },
}
# roapi: shipped images cannot load a postgres source (connectorx panic in
# v0.10.0/v0.12.0; :latest panics in the UI router) and pre-load tables into
# memory anyway (no live federation) => only the CSV group-by is comparable.
QUERIES["roapi"] = {"q3_csv_group": QUERIES["spice"]["q3_csv_group"]}

CONN = {
    "rustrino": {"proto": "pgwire", "port": 5433, "container": "rust-engine-bench-rustrino-1"},
    "spice":    {"proto": "http",   "port": 8090, "container": "rust-engine-bench-spice-1",
                  "url": "http://localhost:8090/v1/sql"},
    # roapi pgwire trips psycopg2 (PGRES_TUPLES_OK w/ no message) -> use HTTP
    "roapi":    {"proto": "http",   "port": 8084, "container": "rust-engine-bench-roapi-1",
                  "url": "http://localhost:8084/api/sql"},
}


def pg_connect(port):
    import psycopg2
    return psycopg2.connect(host="localhost", port=port, user="postgres",
                            password="bench", dbname="benchdb", connect_timeout=10)


def run_query_pgwire(conn, sql):
    cur = conn.cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    cur.close()
    return rows


def run_query_http(session, url, sql):
    r = session.post(url, data=sql, headers={"Content-Type": "text/plain"}, timeout=120)
    r.raise_for_status()
    return r.json()


def container_pid(name):
    out = subprocess.check_output(["docker", "inspect", "-f", "{{.State.Pid}}", name])
    return int(out.strip())


def vmrss_kb(pid):
    with open(f"/proc/{pid}/status") as f:
        for line in f:
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("engine", choices=list(CONN))
    ap.add_argument("--clients", type=int, default=8)
    ap.add_argument("--duration", type=int, default=60)
    ap.add_argument("--warmup", type=int, default=10)
    args = ap.parse_args()

    eng, cfg, queries = args.engine, CONN[args.engine], QUERIES[args.engine]
    pid = container_pid(cfg["container"])
    idle_rss = vmrss_kb(pid)
    print(f"[{eng}] pid={pid} idle VmRSS={idle_rss} kB")

    # one connectivity + correctness pass: every query must return rows
    if cfg["proto"] == "pgwire":
        probe = pg_connect(cfg["port"])
        for qn, sql in queries.items():
            rows = run_query_pgwire(probe, sql)
            print(f"[{eng}] {qn}: {rows[:3]}")
        probe.close()
    else:
        import requests
        s = requests.Session()
        for qn, sql in queries.items():
            rows = run_query_http(s, cfg["url"], sql)
            print(f"[{eng}] {qn}: {str(rows)[:120]}")

    samples, lat, stop = [], {qn: [] for qn in queries}, threading.Event()
    rec = threading.Event()  # only record latencies after warmup

    def sampler():
        while not stop.is_set():
            v = vmrss_kb(pid)
            if v:
                samples.append((time.time(), v, rec.is_set()))
            time.sleep(0.5)

    def worker(wid):
        if cfg["proto"] == "pgwire":
            conn = pg_connect(cfg["port"])
            runq = lambda sql: run_query_pgwire(conn, sql)
        else:
            import requests
            s = requests.Session()
            runq = lambda sql: run_query_http(s, cfg["url"], sql)
        names = list(queries)
        i = wid  # stagger the round-robin start per worker
        while not stop.is_set():
            qn = names[i % len(names)]
            t0 = time.perf_counter()
            try:
                runq(queries[qn])
                ms = (time.perf_counter() - t0) * 1000
                if rec.is_set():
                    lat[qn].append(ms)
            except Exception as e:
                if rec.is_set():
                    lat[qn].append(-1.0)
                time.sleep(0.2)
            i += 1

    threads = [threading.Thread(target=sampler, daemon=True)]
    threads += [threading.Thread(target=worker, args=(w,), daemon=True) for w in range(args.clients)]
    for t in threads:
        t.start()
    time.sleep(args.warmup)
    rec.set()
    time.sleep(args.duration)
    stop.set()
    for t in threads[1:]:
        t.join(timeout=10)

    load_rss = [v for (_, v, r) in samples if r]
    summary = {
        "engine": eng, "proto": cfg["proto"], "clients": args.clients,
        "duration_s": args.duration, "idle_rss_kb": idle_rss,
        "load_rss_kb": {"peak": max(load_rss), "mean": round(statistics.mean(load_rss))},
        "queries": {},
    }
    for qn, vals in lat.items():
        ok = sorted(v for v in vals if v >= 0)
        errs = len(vals) - len(ok)
        if ok:
            summary["queries"][qn] = {
                "n": len(ok), "errors": errs,
                "p50_ms": round(ok[len(ok) // 2], 1),
                "p99_ms": round(ok[min(len(ok) - 1, int(len(ok) * 0.99))], 1),
                "mean_ms": round(statistics.mean(ok), 1),
            }
        else:
            summary["queries"][qn] = {"n": 0, "errors": errs}

    os.makedirs("results", exist_ok=True)
    out = f"results/underload-{eng}.json"
    with open(out, "w") as f:
        json.dump(summary, f, indent=2)
    print(json.dumps(summary, indent=2))
    print(f"written {out}")


if __name__ == "__main__":
    main()
