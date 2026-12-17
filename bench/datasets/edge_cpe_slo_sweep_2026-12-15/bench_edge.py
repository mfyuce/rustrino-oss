#!/usr/bin/env python3
"""Edge-CPE variant of bench3.py (podman, cgroup v2). SLO sweep bench (v3 of bench2.py): identical SQL on Rustrino (pgwire :5433) and Trino (HTTP :8080).

Usage: bench_edge.py <rustrino|trino> --pid HOSTPID --out FILE [--clients 8] [--duration 60] [--warmup 30]
Every query is first run once and its rows are printed (correctness probe); then N clients
round-robin the four queries. Latency = wall time incl. full result fetch. The engine
container's VmRSS (/proc, host PID) and its cgroup-v1 memory usage (usage_in_bytes, total_rss)
are sampled at 2 Hz. Errors are counted, not hidden; queries still running when the window closes
are counted as unfinished (they never enter the latency percentiles).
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
QUERIES_QW = {  # mixed-source set (W4): Quickwit catalog + TVF + PostgreSQL, Rustrino only
    "q1_pg_filter": QUERIES["q1_pg_filter"],
    "q5_qw_group": "SELECT severity, count(*) AS n FROM qw.default.logs GROUP BY severity ORDER BY n DESC",
    "q6_qw_tvf": "SELECT count(*) AS n FROM qw_raw('logs', 'severity:error', 1000, 0, 9999999999)",
    "q7_qw_pg_join": ("SELECT d.region, sum(a.n) AS n FROM (SELECT site_id, count(*) AS n FROM qw.default.logs GROUP BY site_id) a "
                      "JOIN (SELECT DISTINCT site_id, region FROM data.public.devices) d ON a.site_id = d.site_id "
                      "GROUP BY d.region ORDER BY n DESC"),
}
QUERIES_SQLITE = {k: v.replace(".public.", ".main.") for k, v in QUERIES.items()}  # Rustrino only
CONTAINER = {"rustrino": "edge-rustrino", "trino": "edge-trino"}
CG = None


def cg_read(name):
    try:
        with open(f"{CG}/{name}") as f:
            return f.read()
    except OSError:
        return None


def cg_usage():  # cgroup v2: memory.current, anon from memory.stat
    u = cg_read("memory.current")
    st = cg_read("memory.stat") or ""
    rss = next((int(l.split()[1]) for l in st.splitlines() if l.startswith("anon ")), None)
    return (int(u) // 1024 if u else None, rss // 1024 if rss is not None else None)



def connect(engine):
    if engine == "rustrino":
        import psycopg2
        c = psycopg2.connect(host="127.0.0.1", port=15433, user="postgres", password="bench",
                             dbname="benchdb", connect_timeout=10)
        c.autocommit = True
        return c
    import trino
    return trino.dbapi.connect(host="127.0.0.1", port=18080, user="bench", request_timeout=120)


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
    ap.add_argument("--set", choices=["pg", "qw", "sqlite"], default="pg")
    ap.add_argument("--pid", type=int, required=True)
    a = ap.parse_args()
    global QUERIES
    if a.set == "qw":
        QUERIES = QUERIES_QW
    elif a.set == "sqlite":
        QUERIES = QUERIES_SQLITE
    global CG
    pid = a.pid
    with open(f"/proc/{pid}/cgroup") as f:
        CG = "/sys/fs/cgroup" + f.read().strip().split("::", 1)[1]
    summary = {"cgroup": CG, "engine": a.engine, "clients": a.clients, "duration_s": a.duration,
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
    cgs, inflight = [], [0]
    lock = threading.Lock()

    def sampler():
        while not stop.is_set():
            v = vmrss_kb(pid)
            samples.append((rec.is_set(), v))
            if rec.is_set():
                cgs.append(cg_usage())
            time.sleep(0.5)

    def worker(w):
        conn = None
        names, i = list(QUERIES), w
        while not stop.is_set():
            qn = names[i % len(names)]
            t0 = time.perf_counter()
            with lock:
                inflight[0] += 1
            try:
                if conn is None:
                    conn = connect(a.engine)
                run(conn, QUERIES[qn])
                with lock:
                    inflight[0] -= 1
                if rec.is_set():
                    lat[qn].append((time.perf_counter() - t0) * 1000)
            except Exception:
                with lock:
                    inflight[0] -= 1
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
    with lock:
        summary["unfinished_at_end"] = inflight[0]
    for t in ts[1:]:
        t.join(timeout=15)
    load = [v for r, v in samples if r and v]
    summary["load_rss_kb"] = {"peak": max(load), "mean": round(statistics.mean(load))} if load else None
    cu = [u for u, _ in cgs if u]; cr = [r for _, r in cgs if r]
    summary["cgroup_kb"] = {"usage_peak": max(cu) if cu else None, "rss_peak": max(cr) if cr else None}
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
