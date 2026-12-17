# Rustrino reproduction stack (synthetic, self-contained)

A `docker compose` stack that stands up **synthetic** versions of the four
production connector sources (Quickwit, PostgreSQL, Prometheus, OpenAPI), the
Rustrino engine, and Grafana pre-wired with a synthetic dashboard corpus, so the
connector surface and the Trino->Rustrino query compatibility can be validated
end to end. No production data or internal identifiers are used.

## What it validates
- Rustrino's pgwire endpoint serving Grafana's standard PostgreSQL data source.
- Quickwit via **full SQL** over catalog tables (`qw.default.<index>`, with GROUP BY/WHERE
  aggregation and predicate pushdown) plus the `qw_raw`/`qw_agg` TVFs; PostgreSQL relational
  SQL; Prometheus `prom_query`; OpenAPI `oa_get` -- all planning and executing end to end.
- The audit-and-fix methodology (paper Section V.B / Supplementary S-2) against a
  synthetic corpus, using `harness/audit/categorize_audit_errors.py`.

> The synthetic corpus demonstrates connector-surface and query compatibility.
> The paper's exact 98.3% figure is specific to the production corpus and is not
> reproduced verbatim by synthetic data.

## Prerequisites
- Docker + Docker Compose.
- The Rustrino engine image. The engine source is at https://github.com/mfyuce/rustrino-oss (Apache 2.0);
  build it once from the source root:
  ```
  docker build -t rustrino:dev -f Dockerfile .
  ```

## Run
```
RUSTRINO_PG_PASSWORD=repro docker compose -f repro/compose.yml up
```
Open Grafana at http://localhost:3000 (admin/admin); the synthetic dashboards are
provisioned automatically against the Rustrino datasource. Optional Trino
comparison side (paper baseline): add `--profile compare` (see `compose.yml`).

## Layout
| path | contents |
|------|----------|
| `compose.yml` | self-contained stack |
| `connectors/` | Rustrino connector configs (point at the compose services) |
| `seed/postgres/init.sql` | synthetic relational data (sites/devices/events) |
| `seed/quickwit/` | synthetic index config + documents + `seed.sh` |
| `seed/prometheus/` | `prometheus.yml` + synthetic-series `push.sh` |
| `seed/openapi/` | static synthetic REST responses for `oa_get` |
| `dashboards/` | synthetic Grafana dashboard corpus |
| `grafana-provisioning/` | datasource + dashboard providers |

All data here is synthetic. The engine source, Dockerfile and Helm chart are at
https://github.com/mfyuce/rustrino-oss.
