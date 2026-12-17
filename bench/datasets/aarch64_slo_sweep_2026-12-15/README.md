# Latency-objective budget sweep on the aarch64 server (2026-12-14/15)

Objective: no errors, every query type completed, p99 below 10 s per type, in all 3 repetitions.

- `run_slo.sh`, `bench3.py`: Rustrino, stock Trino 479 and tuned Trino (`Dockerfile.trino-trimmed`) at seven
  equal budgets, 0.25 CPU/128 MiB to 8 CPU/8 GiB, with 1, 8 and 16 clients. Results in `out/`, plans in `out/explain/`.
- `run_qw.sh`, `seed_qw.py`: Rustrino only, synthetic 1M-document Quickwit index plus PostgreSQL, connector response
  cache off (`cache_ttl_secs: 0`), four budgets up to 2 CPU/2 GiB. Results in `out_qw/`.
  An earlier run with the default 60 s cache measured cache hits and was discarded.
- `analyze_slo.py DIR`: prints the pass table (`SUMMARY.txt`, `out_qw/SUMMARY.txt`).

All data is synthetic (`seed/`, `seed_qw.py`). cgroup v1 host; PostgreSQL and Quickwit ran without limits beside the engine.
