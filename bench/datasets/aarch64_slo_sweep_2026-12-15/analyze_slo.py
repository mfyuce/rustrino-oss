#!/usr/bin/env python3
"""Summarise an SLO sweep (run_slo.sh on the ARM host, run_edge.sh / run_sqlite.sh on the edge CPE).

SLO per (engine, budget, clients, rep): the engine started, the correctness probe passed, zero
query errors, every query type completed at least once in the window, and p99 < 10 s for every
query type. (The harness's `unfinished_at_end` is not used: under closed-loop load every client is
mid-query when the window closes; the completion floor is what stops a near-idle engine from
passing on the p99 of a handful of queries.)
A budget passes at a client count when all reps pass. Usage: analyze_slo.py OUTDIR [--md]
"""
import glob, json, os, re, sys
from collections import defaultdict

out = sys.argv[1]
SLO_MS = 10_000
runs = defaultdict(dict)        # (eng, budget) -> rep -> {clients: verdict dict}
starts = defaultdict(list)      # (eng, budget) -> startup seconds / 'NOSTART'
idle = defaultdict(list)
for line in open(os.path.join(out, "log.txt")):
    m = re.match(r"(\S+)_(\d*\.?\d+)cpu_(\d+[mg])_r(\d+) (\S+)(.*)", line.strip())
    if not m:
        continue
    eng, cpu, mem, rep, kind, rest = m.groups()
    key = (eng, f"{cpu}:{mem}")
    if kind == "ready":
        starts[key].append(float(rest.split("=")[1]))
    elif kind == "NOSTART":
        starts[key].append("NOSTART" + (" oom" if "oom=true" in rest else ""))
    elif kind == "SKIPMEM":
        starts[key].append("SKIPMEM")
    elif kind == "idle60":
        r = re.search(r"VmRSS: (\d+)", rest)
        if r:
            idle[key].append(int(r.group(1)) // 1024)

for f in sorted(glob.glob(os.path.join(out, "*_c*.json"))):
    m = re.match(r"(\S+)_(\d*\.?\d+)cpu_(\d+[mg])_r(\d+)_c(\d+)\.json", os.path.basename(f))
    if not m:
        continue
    eng, cpu, mem, rep, cl = m.groups()
    d = json.load(open(f))
    q = d["queries"]
    errs = sum(v["errors"] for v in q.values())
    worst = max((v.get("p99_ms", float("inf")) for v in q.values()), default=float("inf"))
    floor = all(v["n"] >= 1 for v in q.values())
    ok = (not d.get("probe_error")) and errs == 0 and floor and worst < SLO_MS
    runs[(eng, f"{cpu}:{mem}")].setdefault(rep, {})[int(cl)] = dict(
        ok=ok, errs=errs, worst_p99=worst, n=sum(v["n"] for v in q.values()),
        peak_cg=(d.get("cgroup_kb") or {}).get("usage_peak"))

def mib(b):
    m = b.split(":")[1]
    return int(m[:-1]) * (1024 if m.endswith("g") else 1)

keys = sorted(set(starts) | set(runs), key=lambda k: (mib(k[1]), float(k[1].split(":")[0]), k[0]))
print("engine      budget      start_s          idleRSS  | c1 / c8 / c16: pass(reps) worst-p99-s errs completed")
for k in keys:
    st = starts[k]
    sts = ",".join(f"{s:.0f}" if isinstance(s, float) else s for s in st)
    cells = []
    for cl in (1, 8, 16):
        rs = [runs[k][r][cl] for r in sorted(runs[k]) if cl in runs[k][r]]
        if not rs:
            cells.append("-")
            continue
        npass = sum(r["ok"] for r in rs)
        allok = npass == len(st) and len(rs) == len(st)
        w = max(r["worst_p99"] for r in rs)
        cells.append(f"{'PASS' if allok else 'fail'}({npass}/{len(st)}) {w/1000:.1f}s e{sum(r['errs'] for r in rs)} n{min(r['n'] for r in rs)}")
    print(f"{k[0]:11s} {k[1]:11s} {sts:16s} {','.join(map(str, idle[k])):8s} | " + " | ".join(cells))

print("\nSmallest budget meeting the SLO (all reps):")
for eng in sorted({k[0] for k in keys}):
    for cl in (1, 8, 16):
        best = None
        for k in keys:
            if k[0] != eng:
                continue
            rs = [runs[k][r].get(cl) for r in runs[k]]
            if rs and all(r and r["ok"] for r in rs) and len(rs) == len(starts[k]):
                best = k[1]
                break
        print(f"  {eng:11s} c{cl:<3d} {best or 'none'}")
