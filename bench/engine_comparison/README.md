# Apples-to-apples comparison: Rustrino vs other Rust/native engines

**Status: MEASURED (idle 2026-06-09, under-load 2026-06-11).** Results: `results/idle-and-size.md` + `results/underload-2026-06-11.md`
(+ raw `results/underload-*.json`). Harness: `compose.yml` (profile per engine) + `bench.py`
(servers) + `bench_duckdb.py` (embedded leg). Headline: only Spice.ai could run the live
PG+CSV federation workload besides Rustrino; vs Spice, Rustrino = ~2x smaller RSS, lower
median on 3/4 queries, but Spice wins q2 + tails + aggregate throughput -> "competitive,
not superior" held, the measured claim is the footprint.
Goal: a fair, measured RAM / CPU / disk / latency comparison of Rustrino against similar
Rust/native engines, so we can replace the current qualitative design-space framing with real
numbers where it is honest to do so.

## The fairness problem (and the honest common workload)
The competitors do NOT have Rustrino's Quickwit/Prometheus/OpenAPI connectors, so we CANNOT
run the production observability workload on them. A true apples-to-apples comparison must use
a **common-denominator workload all engines support**:

> Federate a **PostgreSQL** table with a local **CSV/Parquet** file and run equivalent
> queries (filter, join, group-by, and a PG+file federation join).

All four engines can do this:
- **Rustrino** (Rust, DataFusion): `pg` connector + CSV connector.
- **DuckDB** (C++): `postgres_scanner` + `read_csv`/`read_parquet`.
- **Spice.ai** (Rust, DataFusion): postgres connector + file dataset.
- **Roapi** (Rust, DataFusion): postgres + CSV/Parquet datasets.

## What we measure (same host, same data, same queries, caching off, single instance)
1. **Idle RSS** — each engine started, no query.
2. **RSS under load** — during N concurrent clients running the common queries.
3. **Query latency** — p50/p99 (warm) for each common query.
4. **Disk** — container image / binary size.

## Honest expectations (to verify, not assume)
- vs Spice.ai/Roapi (also DataFusion+Arrow): footprint/latency likely **comparable** (shared
  engine core) -> the honest result is "competitive," not "superior."
- vs DuckDB (C++): DuckDB is often **faster on pure analytics**; Rustrino's edge is the
  connector/federation model + pgwire, not raw analytic throughput.
- Report whatever the numbers show. NO superiority claim without the measurement (S4 lesson).

## Layout (to build next)
- `compose.yml` — postgres + a data generator + the four engines + a runner. [TODO]
- `seed/` — synthetic PG schema/data (reuse the repro `init.sql`) + a CSV/Parquet export. [TODO]
- `queries/` — the common queries, one variant per engine where dialects differ. [TODO]
- `measure.sh` — idle + under-load RSS sampling, latency timing, image sizes -> `results/`. [TODO]
- `results/` — captured CSVs + a summary. [TODO]

## Next steps
1. Build/confirm engine images (rustrino:dev exists; pull spiceai/roapi; duckdb CLI).
2. Wire each to the same Postgres + file; verify the common queries return identical results.
3. Run idle + under-load measurements; capture results.
4. Synthesize an apples-to-apples table for the revision (honest framing per above).
