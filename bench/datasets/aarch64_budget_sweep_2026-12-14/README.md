# Equal-budget sweep on aarch64 (2026-12-14) -> main.tex sec:eval:matched, tab:matched

Host: Arm Neoverse-N1, 80 cores, 512 GB, Linux 5.4, Docker 28.1 (out/lscpu.txt, out/images.txt).
Budgets via Docker cpus/mem_limit (swap off), same for both engines. 3 runs per engine per budget, interleaved.
Workload: two PostgreSQL 16 catalogs (seed/), 4 queries (bench2.py), 8 clients, 30 s warm-up + 60 s window.

Files: out/log.txt (ready time, idle RSS at 120 s, OOM/restart state per run);
out/<engine>_<budget>_rN.json (per-query n/errors/p50/p99, load RSS); *_nostart.log when the engine never became ready.
- rustrino_*: run_matched.sh; trino_*: stock trinodb/trino:479 arm64 image (heap = 80% of limit).
- trinotrim_*: run_trimmed.sh + Dockerfile.trino-trimmed (only postgresql + geospatial plugins).
  128m: ready after 258-270 s, every query fails (TOO_MANY_REQUESTS_FAILED); 256m: 0 queries; 512m: 30-39.
- out/invalid_trimmed_nogeo/: first trimmed attempt without geospatial (Trino exits 100, Unknown type Geometry). Not used.
- out/idle_timeline.txt: 10-min idle RSS series used in fig:idle-timeline.
Note: VmHWM occasionally reads lower than an earlier sample with no restart; peaks reported from the 2 Hz RSS sampler.
