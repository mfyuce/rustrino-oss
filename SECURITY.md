# Security Policy

## Supported versions

During the pre-1.0 (alpha) phase, only `master` HEAD and the latest published tag
are actively supported. Backport patches to older alpha/pre-release tags are not
provided.

| Version | Supported |
|---|:---:|
| master HEAD | ✓ |
| Latest tag | ✓ |
| Older tags | ✗ |

## Reporting a vulnerability

**Do not open a GitHub Issue for security vulnerabilities.**
Instead, contact us directly by email:

**mfyuce@gmail.com**

Please include:

- Affected crate / file / commit (if known).
- Steps to reproduce or a minimal PoC.
- Estimated severity (e.g. RCE, information disclosure, DoS).
- Your preference for coordinated disclosure.

## Response timeline

Pre-1.0 best-effort: initial response within 7 days, assessment result within 30 days.
Confirmed critical vulnerabilities will be patched to master as quickly as possible,
followed by a new alpha tag.

## Scope

**In scope**: `rustrino-server` (HTTP `:8765`, pgwire `:5433`), DataFusion query execution
path, connector implementations (quickwit, postgres, prometheus, openapi), GeoIP UDFs,
config loader (file reading, environment variables).

**Out of scope**:
- Upstream dependencies (DataFusion, datafusion-postgres, datafusion-table-providers,
  axum, tokio-postgres, reqwest, etc.) — report to the relevant upstream project.
- External services (Quickwit, PostgreSQL, Prometheus server) — report to their
  respective security channels.
- `vendor/datafusion-table-providers/` patch: only the changes listed in
  `RUSTRINO_PATCH.md` are in scope; upstream code is the upstream's responsibility.
- MMDB databases (MaxMind/IP2Location): not committed to the repo; users supply
  their own files.

## Known security notes

- The pgwire and HTTP interfaces **do not enforce authentication** (V1 design targets
  deployment behind k8s NetworkPolicy / mTLS sidecar). Direct internet exposure
  is not recommended.
- Connector credentials are supplied via **environment variables** (`password_env`
  config field), never stored as plain text in config files; config files are
  gitignored.
- `RUSTRINO_CONN_DIR` can be used to read arbitrary files; it should be configured
  only by trusted operators.
