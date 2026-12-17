#!/usr/bin/env python3
"""Generate a synthetic Grafana dashboard corpus for the Rustrino repro stack.

Emits N dashboards (default 100) exercising the four connector query surfaces
through Rustrino's pgwire, using ONLY query shapes verified to work against the
synthetic stack:
  - PostgreSQL : JOIN / GROUP BY / count(col)  (bare count(*) is avoided; it hits
                 a known DataFusion count-pushdown quirk on the pg connector)
  - Quickwit   : full SQL over the catalog table qw.default.<index> (GROUP BY / WHERE
                 push down to Quickwit aggregations/search) -- the predominant form;
                 plus the explicit qw_raw / qw_agg TVF forms
  - Prometheus : prom_query(query, start, end, step)

No production data or internal identifiers are used.

Usage:  python3 generate.py [N]
"""
import json
import os
import sys

N = int(sys.argv[1]) if len(sys.argv) > 1 else 100
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)))
DS = {"type": "postgres", "uid": "rustrino"}

SEVERITIES = ["info", "warn", "error"]
SITES = ["site-alpha", "site-bravo", "site-charlie", "site-delta"]
EPOCH = "0, 9999999999"  # wide synthetic time range for qw_* (unix seconds)


def target(sql, fmt="table"):
    return {"refId": "A", "format": fmt, "rawSql": sql, "datasource": DS}


def panel(pid, x, y, title, sql):
    return {
        "id": pid,
        "title": title,
        "type": "table",
        "gridPos": {"h": 8, "w": 12, "x": x, "y": y},
        "datasource": DS,
        "targets": [target(sql)],
    }


def queries(seed):
    sev = SEVERITIES[seed % 3]
    site = SITES[seed % 4]
    # (title, rawSql) — every query is a verified-working shape.
    return [
        ("PG: devices by status",
         "SELECT status, count(device_id) AS n FROM pg.public.devices GROUP BY status ORDER BY status"),
        ("PG: devices by region",
         "SELECT s.region, count(d.device_id) AS n FROM pg.public.devices d "
         "JOIN pg.public.sites s USING(site_id) GROUP BY s.region ORDER BY s.region"),
        ("PG: devices by role",
         "SELECT role, count(device_id) AS n FROM pg.public.devices GROUP BY role ORDER BY role"),
        ("PG: events by severity",
         "SELECT severity, count(event_id) AS n FROM pg.public.events GROUP BY severity ORDER BY severity"),
        ("PG: recent events",
         "SELECT ts, severity, message FROM pg.public.events ORDER BY ts DESC LIMIT 50"),
        (f"PG: devices in region '{SITES[seed % 4]}'",
         f"SELECT d.hostname, d.role, d.status FROM pg.public.devices d "
         f"JOIN pg.public.sites s USING(site_id) WHERE s.site_name = '{site}' ORDER BY d.hostname LIMIT 50"),
        # Quickwit is queried predominantly as FULL SQL over the catalog table
        # qw.default.<index>; GROUP BY / WHERE push down to Quickwit aggregations
        # and search (R07 agg-pushdown + predicate pushdown).
        ("QW (SQL): logs by severity",
         "SELECT severity, count(*) AS n FROM qw.default.logs GROUP BY severity ORDER BY severity"),
        ("QW (SQL): logs by site",
         "SELECT site, count(*) AS n FROM qw.default.logs GROUP BY site ORDER BY site"),
        (f"QW (SQL): {sev} logs sample",
         f"SELECT severity, site, value FROM qw.default.logs WHERE severity = '{sev}' LIMIT 100"),
        # Explicit TVF forms (escape hatch for raw hits / custom aggregation DSL):
        ("QW (TVF): raw hits",
         f"SELECT severity, site, value FROM qw_raw('logs', '*', 100, {EPOCH}) LIMIT 100"),
        ("QW (TVF): qw_agg hourly histogram",
         f"SELECT * FROM qw_agg('logs', '[histogram(field=timestamp, interval=1h, id=1)]', {EPOCH})"),
        ("Prom: device_up",
         "SELECT * FROM prom_query('device_up', $__unixEpochFrom(), $__unixEpochTo(), '5m')"),
        ("Prom: request_latency_ms",
         "SELECT * FROM prom_query('request_latency_ms', $__unixEpochFrom(), $__unixEpochTo(), '5m')"),
        ("OA: devices (REST)",
         "SELECT id, hostname, role, status FROM oa_get('/devices.json') ORDER BY id"),
        ("OA: devices by role",
         "SELECT role, count(id) AS n FROM oa_get('/devices.json') GROUP BY role ORDER BY role"),
    ]


def dashboard(i):
    panels = []
    for j, (title, sql) in enumerate(queries(i)):
        x = 0 if j % 2 == 0 else 12
        y = (j // 2) * 8
        panels.append(panel(j + 1, x, y, title, sql))
    return {
        "uid": f"repro-{i:03d}",
        "title": f"Synthetic Repro Dashboard {i:03d}",
        "tags": ["repro", "synthetic"],
        "timezone": "utc",
        "schemaVersion": 39,
        "version": 1,
        "time": {"from": "now-30d", "to": "now"},
        "panels": panels,
    }


def main():
    total_q = 0
    for i in range(1, N + 1):
        d = dashboard(i)
        total_q += len(d["panels"])
        with open(os.path.join(OUT, f"repro-{i:03d}.json"), "w") as f:
            json.dump(d, f, indent=2)
    print(f"generated {N} dashboards, {total_q} panel queries into {OUT}")


if __name__ == "__main__":
    main()
