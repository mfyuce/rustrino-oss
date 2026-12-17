# Under-load federation comparison — first full run (2026-06-11)

Common-denominator workload per README: PostgreSQL `events` (1M rows) federated with
local CSV `devices` (10k) + `readings` (1M, ~30MB). Same host (i7-1165G7, 8 threads,
46GB), engines measured **one at a time**, 8 concurrent clients x 60s + 10s warmup,
caching off (Spice `results_cache` explicitly disabled), full result fetch timed.
RSS = container/process `VmRSS` from `/proc`, sampled at 2Hz. Raw JSON in
`results/underload-*.json`; harness = `bench.py` + `bench_duckdb.py` + `compose.yml`.

## Who can even run the workload

| Engine | Live PG+CSV federation | Notes |
|---|---|---|
| Rustrino | **yes** (4/4 queries) | pgwire transport |
| Spice.ai | **yes** (4/4 queries) | HTTP `/v1/sql` (no pgwire); `results_cache` off |
| Roapi v0.12.0 | **no** (1/4) | PG source panics in every shipped image (v0.10.0/v0.12.0: connectorx "runtime within runtime"; `:latest`: UI-router panic at startup). Design = `to_mem_table` snapshot, NOT live federation. CSV q3 only, via HTTP (its pgwire trips psycopg2). |
| DuckDB 1.5.3 | yes (4/4, embedded) | library not server: 8 threads in one python process (`postgres_scanner` + `read_csv`); reference point, not a deployment peer |

## Memory (VmRSS)

| Engine | Idle (sources wired) | Under-load mean | Under-load peak |
|---|---|---|---|
| Rustrino | **88 MB** | **126 MB** | **132 MB** |
| Spice.ai | 166 MB | 271 MB | 279 MB |
| Roapi (CSV-only, in-mem) | 64 MB | 112 MB | 114 MB |
| DuckDB (embedded+python) | 92 MB after probe | 495 MB | 544 MB |

## Latency, warm, 8 clients (p50 / p99 ms) and 60s completed-query counts

| Query | Rustrino | Spice.ai | Roapi | DuckDB |
|---|---|---|---|---|
| q1 PG filter+count | **257** / 2787 (n=138) | 342 / **1405** (n=177) | — | 376 / 833 (n=122) |
| q2 PG group-by | 1527 / 3268 (n=141) | **681 / 2241** (n=177) | — | 1118 / 2311 (n=125) |
| q3 CSV group-by (1M) | **158 / 334** (n=139) | 274 / 581 (n=175) | 94 / 196 (n=4895, in-mem) | 1558 / 2511 (n=120) |
| q4 PG+CSV join | **764** / 2408 (n=140) | 1062 / **2331** (n=180) | — | **804 / 1458** (n=122) |

Zero query errors on every engine.

## Honest read (for the revision text)

1. **The README's expectation held: "competitive, not superior."** Rustrino vs
   Spice.ai (both DataFusion): Rustrino has the lower median on 3 of 4 queries and
   ~2x smaller RSS (idle 88 vs 166 MB, peak 132 vs 279 MB); Spice has the better q2,
   better p99 tails on q1/q2, and ~27% higher aggregate throughput (709 vs 558
   completed queries/60s). Mixed per-query picture -> claim *footprint advantage*
   (measured), NOT performance superiority.
2. **The capability gap is real and now measured, not asserted:** of the Rust
   alternatives, only Spice.ai could run the live federation workload at all.
   Roapi's shipped images cannot load a PG source (panics), and its model is a
   startup snapshot, not live federation.
3. **DuckDB reference:** strongest p99 stability on PG-side queries, but the
   embedded single-process shape is a different deployment model, and per-query
   CSV re-parse made q3 its slowest (1.6s p50). RSS includes the python host.
4. Caveats to state if used in the paper: protocol differs per engine (pgwire vs
   HTTP — result sets are tiny aggregates, so transport overhead is secondary);
   single host, single run, 60s windows; Roapi/DuckDB legs are partial by nature.
