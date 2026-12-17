# Rustrino: measurement data and harnesses

Data behind the tables and figures of the paper on Rustrino, a low-footprint federated SQL engine written in Rust
(M. F. Yuce). Engine source: https://github.com/mfyuce/rustrino-oss (Apache 2.0). These files are also kept there under `bench/`.

| directory | contents |
|---|---|
| `datasets/` | raw measurements: dashboard crawls, burst latency, query types, CPU, memory budgets, cold starts, idle timelines, value-parity classes, aarch64 server and edge-device sweeps |
| `harness/` | `rrbench` load generator (Rust) and the Playwright crawl, audit and parity specs |
| `repro/`, `base/repro/` | docker compose stack with synthetic data; `base/` also holds the synthetic 100-dashboard corpus and the first series of datasets |
| `engine_comparison/` | Rustrino against other native engines on a PostgreSQL + CSV workload |

Dashboard titles, folders and ids are pseudonyms (`dashboard-NNN`, `folder-NN`), the same across files. Production SQL,
host names, addresses and result values are not included. `engine_comparison/seed/csv/readings.csv` (30 MB, synthetic)
can be regenerated with `engine_comparison/seed/gen_csv.py`.
