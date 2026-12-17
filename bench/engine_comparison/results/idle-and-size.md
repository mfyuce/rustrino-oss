# Rust/native engine comparison — idle footprint & image size (first data points, 2026-06-09)

Minimal start, no dataset loaded (rough baseline runtime footprint). Same host.
Meaningful PG+file-federation idle and under-load numbers are the next step.

| Engine | Image size (disk) | Idle RSS (minimal start) | pgwire |
|---|---|---|---|
| Rustrino (rustrino:dev) | 201 MB | ~7 MiB | yes |
| Roapi (ghcr latest) | 227 MB | (latest image: startup panic, axum/matchit UI bug) | yes |
| Spice.ai (spiceai/spiceai:latest) | 549 MB | ~25.5 MiB | no |

Notes:
- Rustrino has the smallest image and the lowest idle RSS among the Rust/DataFusion servers
  (~3.7x smaller idle than Spice.ai). DuckDB is embedded (no server), measured separately.
- Idle-without-data is a rough baseline; the federation (PG + CSV/Parquet) idle and under-load
  RSS + query latency are the meaningful next measurements.
