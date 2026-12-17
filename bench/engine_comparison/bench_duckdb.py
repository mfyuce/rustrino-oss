#!/usr/bin/env python3
"""DuckDB (embedded, C++) leg of the comparison — same data, same queries.

DuckDB is a library, not a server: 8 worker threads in ONE process, each with
its own connection (ATTACH postgres + CSV views), process VmRSS sampled the
same way. Not directly comparable to the servers on deployment shape; it is
the raw-analytics reference point.
"""
import json, os, statistics, threading, time
import duckdb

PG_DSN = "host=localhost port=25432 dbname=benchdb user=postgres password=bench"
CLIENTS, DURATION, WARMUP = 8, 60, 10

QUERIES = {
    "q1_pg_filter": "SELECT count(event_id) AS n FROM pgdb.public.events WHERE severity = 'error'",
    "q2_pg_group": "SELECT severity, count(event_id) AS n FROM pgdb.public.events GROUP BY severity ORDER BY n DESC",
    "q3_csv_group": "SELECT metric, avg(value) AS v, count(device_id) AS n FROM readings GROUP BY metric ORDER BY n DESC",
    "q4_fed_join": ("SELECT d.region, count(e.event_id) AS n FROM pgdb.public.events e "
                     "JOIN devices d ON e.device_id = d.device_id "
                     "WHERE e.severity <> 'info' GROUP BY d.region ORDER BY n DESC"),
}


def connect():
    con = duckdb.connect()
    con.execute("INSTALL postgres; LOAD postgres;")
    con.execute(f"ATTACH '{PG_DSN}' AS pgdb (TYPE postgres, READ_ONLY)")
    con.execute("CREATE VIEW devices AS SELECT * FROM read_csv('seed/csv/devices.csv')")
    con.execute("CREATE VIEW readings AS SELECT * FROM read_csv('seed/csv/readings.csv')")
    return con


def vmrss_kb():
    with open("/proc/self/status") as f:
        for line in f:
            if line.startswith("VmRSS:"):
                return int(line.split()[1])


def main():
    probe = connect()
    for qn, sql in QUERIES.items():
        print(f"[duckdb] {qn}: {probe.execute(sql).fetchall()[:3]}")
    probe.close()
    idle = vmrss_kb()
    print(f"[duckdb] idle-ish VmRSS after probe: {idle} kB")

    samples, lat, stop = [], {qn: [] for qn in QUERIES}, threading.Event()
    rec = threading.Event()

    def sampler():
        while not stop.is_set():
            samples.append((vmrss_kb(), rec.is_set()))
            time.sleep(0.5)

    def worker(wid):
        con = connect()
        names = list(QUERIES)
        i = wid
        while not stop.is_set():
            qn = names[i % len(names)]
            t0 = time.perf_counter()
            try:
                con.execute(QUERIES[qn]).fetchall()
                if rec.is_set():
                    lat[qn].append((time.perf_counter() - t0) * 1000)
            except Exception:
                if rec.is_set():
                    lat[qn].append(-1.0)
                time.sleep(0.2)
            i += 1

    threads = [threading.Thread(target=sampler, daemon=True)]
    threads += [threading.Thread(target=worker, args=(w,), daemon=True) for w in range(CLIENTS)]
    for t in threads:
        t.start()
    time.sleep(WARMUP)
    rec.set()
    time.sleep(DURATION)
    stop.set()
    for t in threads[1:]:
        t.join(timeout=10)

    load = [v for (v, r) in samples if r]
    summary = {
        "engine": "duckdb-embedded", "proto": "in-process", "clients": CLIENTS,
        "duration_s": DURATION, "idle_rss_kb": idle,
        "load_rss_kb": {"peak": max(load), "mean": round(statistics.mean(load))},
        "note": "single process, 8 threads, one duckdb connection each; RSS includes the python host process",
        "queries": {},
    }
    for qn, vals in lat.items():
        ok = sorted(v for v in vals if v >= 0)
        summary["queries"][qn] = {
            "n": len(ok), "errors": len(vals) - len(ok),
            "p50_ms": round(ok[len(ok) // 2], 1),
            "p99_ms": round(ok[min(len(ok) - 1, int(len(ok) * 0.99))], 1),
            "mean_ms": round(statistics.mean(ok), 1),
        } if ok else {"n": 0, "errors": len(vals)}

    os.makedirs("results", exist_ok=True)
    with open("results/underload-duckdb.json", "w") as f:
        json.dump(summary, f, indent=2)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
