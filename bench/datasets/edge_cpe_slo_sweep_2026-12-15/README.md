# Edge CPE run of the SLO sweep (2026-12-14/15)

Device: commercial telecom CPE, i.MX 8M Mini class SoC (4x Cortex-A53 @1.6 GHz), 2 GB RAM,
Linux 5.4, Podman 3.0.1, cgroup v2; the device keeps running its own routing/tunnel/telemetry
services. (Device clock was ~25 days behind; timestamps inside out/ are device time.)

- `run_edge.sh`: PostgreSQL (cores 0-1, 384 MiB) + one engine (cores 2-3, budget) on host
  networking; engines rustrino / trino (stock image, port changed only: `stock_config.properties`)
  / trinotuned (trimmed image + tuned_config, same as ../aarch64_slo_sweep_2026-12-15/run_slo.sh);
  budgets 0.25:128m 0.5:256m 1:512m 2:768m x 3 reps; phases 1/8/16 clients as on the ARM server.
- `run_sqlite.sh` + `make_sqlite.py` + `rr_connectors_sqlite/`: Rustrino-only variant on SQLite
  files (Trino has no bundled SQLite connector).
- `bench_edge.py`: bench3.py with cgroup v2 sampling (memory.current, anon) and host PID input.
- `SUMMARY.txt`: output of `../aarch64_slo_sweep_2026-12-15/analyze_slo.py out`.

Side-loading (no working TLS on the device because of its clock): Python wheels downloaded on
another host (`pip download --platform manylinux2014_aarch64 --python-version 3.9`) and installed
with `--no-index --target pylib`; images moved with `docker save | gzip | podman load`; no pod
(the pod infra image cannot be pulled) and no CNI network, hence host networking.
