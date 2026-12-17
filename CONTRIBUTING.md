# Contributing to Rustrino

## Development environment

- Rust **stable** (no MSRV pin in workspace `Cargo.toml`; CI uses `dtolnay/rust-toolchain@stable`)
- DataFusion 53.1.0 — centralized in `[workspace.dependencies]`
- Local smoke tests require Docker (Postgres / Prometheus) and Quickwit (custom port `:47280`)

```bash
git clone https://github.com/mfyuce/rustrino-oss.git
cd rustrino-oss
cargo build           # workspace + vendor patch
cargo test --workspace
```

## Workspace layout (7 crates)

| Crate | Responsibility |
|---|---|
| `rustrino-core` | `Connector` trait, registry, config loader |
| `rustrino-server` | Binary: DataFusion + axum HTTP + pgwire |
| `rustrino-connector-quickwit` | `qw_raw` / `qw_agg` TVF + `AggsDslCompiler` |
| `rustrino-connector-postgres` | Postgres `CatalogProvider` adapter |
| `rustrino-connector-prometheus` | `prom_instant` / `prom_query` TVF |
| `rustrino-connector-openapi` | `oa_get` TVF + spec-driven V2 |
| `rustrino-udf-geoip` | `ip_to_country/lat/lon` `ScalarUDF` |

`vendor/datafusion-table-providers/` — patched v0.11.0 copy
(`[workspace] exclude = ["vendor"]` + `[patch.crates-io]`).
Patch details: `vendor/datafusion-table-providers/RUSTRINO_PATCH.md`.

## Running the tests

```bash
cargo test --workspace                   # all unit + integration tests
cargo clippy --workspace -- -D warnings  # warnings are errors
cargo fmt --all -- --check
```

CI (`.github/workflows/ci.yml`) runs all three on every PR and push to master.

## Smoke tests (live sources)

Most connectors require a live source. Typical setup:

```bash
# Quickwit (custom port :47280)
docker run -d -p 47280:7280 quickwit/quickwit:latest run

# Postgres
docker run -d --name rustrino-pg -p 15433:5432 \
  -e POSTGRES_PASSWORD=test -e POSTGRES_DB=smoke postgres:16-alpine

# Prometheus
docker run -d --name rustrino-prom -p 19090:9090 \
  -v $PWD/prom-smoke.yml:/etc/prometheus/prometheus.yml:ro \
  prom/prometheus:latest

# Run server
RUSTRINO_PG_PASSWORD=test \
RUSTRINO_GEOIP_COUNTRY_DB=$PWD/geolocation/GeoLite2-Country.mmdb \
RUSTRINO_GEOIP_CITY_DB=$PWD/geolocation/GeoLite2-City.mmdb \
cargo run -p rustrino-server
```

Connector configs live in `conf/connectors/<name>.json`; `<name>.json.example` templates
are committed, actual `<name>.json` files are gitignored (host/port vary per machine).

## Refreshing the vendor patch

When a new `datafusion-table-providers` version is released:

1. `rm -rf vendor/datafusion-table-providers/`
2. Extract the new tarball; copy only `core/`, the parent `Cargo.toml`, `LICENSE`,
   `README.md`, `Makefile`, `rust-toolchain.toml` (skip `python/`, `benches/`).
3. Set `members = ["core"]` in the parent `Cargo.toml` (remove `python`).
4. Re-apply the patch from `vendor/datafusion-table-providers/RUSTRINO_PATCH.md`
   to `core/src/util/ns_lookup.rs` (make `verify_*` functions no-ops).
5. Bump `datafusion = "X.Y.Z"` in workspace `Cargo.toml`; ensure the patch is
   compatible with the new DataFusion version.
6. `cargo build && cargo test --workspace`.

## Adding a new connector

1. Create `crates/rustrino-connector-<name>/` with `Cargo.toml` and `src/`.
2. Add to `members` in the workspace `Cargo.toml`.
3. Implement `Connector` + `ConnectorBuilder` from `rustrino-core`.
4. Add the crate to `crates/rustrino-server/Cargo.toml` deps (optional dep) and
   call `registry.add_builder(...)` in `main.rs` behind `#[cfg(feature = "...")]`.
   Add to `[features]` as an optional feature; include in `full`.
5. Add `conf/connectors/<name>.json.example` and gitignore `<name>.json`.
6. Smoke test: at least one successful query over HTTP `/query`.
7. Update `Dockerfile` with the new feature flag in `--features ...` if shipping to prod.
8. Update internal notes, `README.md`, `SQL_REFERENCE.md`, internal notes, `CHANGELOG.md`.
9. Single commit, push to all remotes.

**For streaming connectors** (push-not-pull: MQTT, CoAP-Observe): use the
`push-to-buffer` pattern from `rustrino-connector-mqtt` — background
`tokio::spawn` drains messages into `rustrino_core::HybridBuffer`; a snapshot
`TableProvider` reads the buffer at `scan()` time.

**For request/response connectors** (HTTP, CoAP GET, GraphQL): follow the
`rustrino-connector-openapi` pattern — lazy `TableProvider` with `supports_filters_pushdown()`,
`scan()` issues the request, `json_to_record_batch` + `align_batch_to_schema` converts
the response.

## Adding a new UDF / UDTF

Implement DataFusion 53 `ScalarUDFImpl` / `TableFunctionImpl` traits.
`ScalarUDFImpl` requires `DynEq + DynHash`; if your struct members do not
derive `PartialEq + Eq + Hash` (e.g. `Arc<dyn ...>`, third-party types),
write manual `impl PartialEq`, `impl Eq`, `impl Hash` using pointer equality.

## Commit style

- Messages in **English**.
- Imperative subject line: `feat(connector): ...` / `fix: ...` / `docs: ...`
- Body: what, why, smoke evidence (if relevant).
- Open a pull request against `main`.

## License

Apache-2.0 — see [LICENSE](LICENSE).
