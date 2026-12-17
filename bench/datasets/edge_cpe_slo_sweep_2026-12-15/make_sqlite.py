#!/usr/bin/env python3
"""Build the SQLite variant of the edge workload: the same rows as seed/01_events.sql and
seed/02_files.sql, in two files (pg.db: events; data.db: devices, readings), so that the
Rustrino-only SQLite run uses the same four queries with schema `main` instead of `public`.
Usage: make_sqlite.py <csv_dir> <out_dir>"""
import csv, datetime, sqlite3, sys, os
csvd, out = sys.argv[1], sys.argv[2]
os.makedirs(out, exist_ok=True)
now = datetime.datetime(2026, 12, 14, tzinfo=datetime.timezone.utc)
for f in ("pg.db", "data.db"):
    p = os.path.join(out, f)
    if os.path.exists(p): os.remove(p)
c = sqlite3.connect(os.path.join(out, "pg.db"))
c.execute("CREATE TABLE events (event_id INTEGER PRIMARY KEY, device_id INTEGER NOT NULL, ts TEXT NOT NULL, severity TEXT NOT NULL, value REAL NOT NULL)")
def ev():
    for g in range(1, 1_000_001):
        sev = "info" if g % 100 < 85 else ("warn" if g % 100 < 95 else "error")
        yield (g, 1 + (g * 7919) % 10000, (now - datetime.timedelta(seconds=g % 2592000)).isoformat(), sev, (g % 1000) / 10.0)
c.executemany("INSERT INTO events VALUES (?,?,?,?,?)", ev())
c.execute("CREATE INDEX idx_events_severity ON events (severity)")
c.commit(); c.execute("ANALYZE"); c.close()
c = sqlite3.connect(os.path.join(out, "data.db"))
c.execute("CREATE TABLE devices (device_id INTEGER PRIMARY KEY, site_id INTEGER, region TEXT, role TEXT)")
c.execute("CREATE TABLE readings (device_id INTEGER, ts_epoch INTEGER, metric TEXT, value REAL)")
for t, n in (("devices", 4), ("readings", 4)):
    with open(os.path.join(csvd, f"{t}.csv")) as f:
        r = csv.reader(f); next(r)
        c.executemany(f"INSERT INTO {t} VALUES ({','.join('?'*n)})", r)
c.commit(); c.execute("ANALYZE"); c.close()
print("ok")
