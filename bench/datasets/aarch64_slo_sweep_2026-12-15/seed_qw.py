#!/usr/bin/env python3
"""Create the synthetic Quickwit index `logs` and ingest N documents (default 1,000,000).
Fields: timestamp (1-min steps from 2026-01-01), severity (info/warn/error/debug), site_id (1..100,
matching devices.site_id in filesdb), device_id (1..10000), value (f64). No production data."""
import json, sys, urllib.request
QW = "http://localhost:7280"
N = int(sys.argv[1]) if len(sys.argv) > 1 else 1_000_000
cfg = {"version": "0.8", "index_id": "logs",
       "doc_mapping": {"mode": "dynamic", "timestamp_field": "timestamp", "field_mappings": [
           {"name": "timestamp", "type": "datetime", "input_formats": ["unix_timestamp"], "fast": True, "fast_precision": "seconds"},
           {"name": "severity", "type": "text", "tokenizer": "raw", "fast": True},
           {"name": "site_id", "type": "i64", "fast": True},
           {"name": "device_id", "type": "i64", "fast": True},
           {"name": "value", "type": "f64", "fast": True}]},
       "indexing_settings": {"commit_timeout_secs": 5}}
req = urllib.request.Request(f"{QW}/api/v1/indexes", data=json.dumps(cfg).encode(), headers={"content-type": "application/json"}, method="POST")
try:
    print("create:", urllib.request.urlopen(req).status)
except urllib.error.HTTPError as e:
    print("create:", e.code, e.read()[:200])
SEV = ["info", "info", "warn", "error", "debug"]
B = 50_000
for start in range(0, N, B):
    lines = []
    for i in range(start, min(N, start + B)):
        lines.append(json.dumps({"timestamp": 1767225600 + i * 60 // 20, "severity": SEV[(i * 7) % 5],
                                 "site_id": 1 + (i * 13) % 100, "device_id": 1 + (i * 31) % 10000, "value": float((i * 17) % 1000) / 10}))
    commit = "force" if start + B >= N else "auto"
    r = urllib.request.urlopen(urllib.request.Request(f"{QW}/api/v1/logs/ingest?commit={commit}", data="\n".join(lines).encode(), method="POST"), timeout=600)
    print(start + len(lines), r.status, flush=True)
