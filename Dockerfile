# syntax=docker/dockerfile:1.7
#
# Multi-stage build: rust:1-slim-bookworm → debian:bookworm-slim runtime.
# reqwest default-tls (native-tls/openssl) → runtime'da `libssl3` + `ca-
# certificates` şart. Vendor patch (datafusion-table-providers) repo'da
# mevcut; build context `vendor/`'ı görür.
#
# Features: graphql (GraphQL connector), coap (CoAP GET + Observe RFC 7641),
# mqtt (MQTT v311+v5 streaming), flight (Arrow Flight SQL server+client).
# Tüm dep'ler pure Rust; ek apt yok.
#
# BuildKit cache mount (`--mount=type=cache`) ile cargo registry + target
# dir build context'leri arasında paylaşılır. CI runner'ı temiz
# başlıyorsa `--cache-from`/`--cache-to type=registry` ile push.sh
# registry'ye export eder; ikinci build dep değişmediyse ~3-5x hızlı.

# ---- Build ----
FROM rust:1-slim-bookworm@sha256:96c0af8cf054fd006435089f0076729716784ec9be485bd655de59c55df105ce AS build
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
        pkg-config libssl-dev libsqlite3-dev clang mold make unixodbc-dev \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY vendor ./vendor

# mold linker: default ld'den ARM'da 10-50x hızlı (20-40 dk → 1-3 dk).
# --mount=type=cache: bağımlılıklar build'ler arası korunur.
ARG TARGETARCH
# sharing=locked: registry AMD ve ARM sıralı erişir — eş zamanlı unpack çakışması önlenir.
# target: her platform kendi snapshot'ını kullanır (${TARGETARCH} ile ayrı id).
RUN --mount=type=cache,id=rustrino-cargo-registry,sharing=locked,target=/usr/local/cargo/registry \
    --mount=type=cache,id=rustrino-cargo-git,sharing=locked,target=/usr/local/cargo/git \
    --mount=type=cache,id=rustrino-target-${TARGETARCH},target=/app/target \
    RUSTFLAGS="-C linker=clang -C link-arg=-fuse-ld=mold" \
    cargo build --release --bin rustrino --features graphql,coap,mqtt,flight \
 && cp target/release/rustrino /usr/local/bin/rustrino \
 && strip /usr/local/bin/rustrino

# ---- Runtime ----
FROM debian:bookworm-slim@sha256:abd67ffcfa541b485a3dff59865ab629aa048a6c613e639d36e7456b0b229241
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates libssl3 libsqlite3-0 libodbc2 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home-dir /app \
        --shell /usr/sbin/nologin rustrino \
    && mkdir -p /app /etc/rustrino/connectors \
    && chown -R rustrino:rustrino /app /etc/rustrino

COPY --from=build /usr/local/bin/rustrino /usr/local/bin/rustrino

USER rustrino
WORKDIR /app
EXPOSE 8765 5433

ENV RUSTRINO_CONN_DIR=/etc/rustrino/connectors \
    RUSTRINO_HTTP_ADDR=0.0.0.0:8765 \
    RUSTRINO_PG_ADDR=0.0.0.0:5433

ENTRYPOINT ["/usr/local/bin/rustrino"]
CMD ["serve"]
