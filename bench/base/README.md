# Rustrino - Reproducibility Artifacts

Measurement datasets and load-generation harnesses behind the quantitative
tables/figures of "Rustrino: A Rust-Native Federated SQL Engine ..." (M. F. Yuce).
The engine source (Apache 2.0), Dockerfile and Helm chart are at https://github.com/mfyuce/rustrino-oss.

## datasets/  (raw numeric series; no deployment-internal identifiers)
- perf_under_load*.csv  : under-load run, per-sample memory (Rustrino RSS / Trino JVM
  heap) and per-dashboard render time -> the under-load figure. Variants: default = Moka,
  _nocache, _redis[_twice[_pinned]].
- {rustrino,trino}_http_n1000*.csv : rrbench burst-latency output, N=1000 concurrent
  connections; per-request elapsed time + success flag -> burst-latency percentile table.
  _np_r2/_r3 = replicates.
- {rustrino,trino}_http_n100*.csv  : N=100 replicate runs (_r1/_r2/_r3).

## harness/rrbench/  (Rust)
rrbench burst-load harness. Accepts a pgwire DSN or HTTP URL, spawns N concurrent
clients, reports p50/p90/p99/max + a per-request CSV. Build: cargo build --release.

## harness/playwright/
Dashboard-crawl specs for the audit/render measurements. Set GRAFANA_BASE to your
Grafana base URL (placeholder GRAFANA_HOST in the source).

## Not included
Production logs, per-panel crawl reports (deep-link URLs), and the migration scripts
are omitted because they carry deployment-internal identifiers.
