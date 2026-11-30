FROM node:26-bookworm-slim AS web
WORKDIR /build/web
COPY web/package.json web/package-lock.json ./
RUN npm ci --include=dev
COPY web/ ./
RUN npm run build

FROM rust:1.99-bookworm AS rust
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev pkg-config \
    && test -f /usr/include/google/protobuf/any.proto && rm -rf /var/lib/apt/lists/*
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY crates/ ./crates/
COPY examples/ ./examples/
RUN cargo build --locked --release -p lakehouse-server

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl libgcc-s1 && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 lakehouse && useradd --uid 10001 --gid 10001 --no-create-home lakehouse \
    && mkdir -p /app/web /data && chown -R 10001:10001 /app /data
COPY --from=rust /build/target/release/lakehouse-server /app/lakehouse-server
COPY --from=web /build/web/dist /app/web/dist
COPY LICENSE /app/LICENSE
USER 10001:10001
WORKDIR /app
ENV LAKEHOUSE_BIND=0.0.0.0:8787 LAKEHOUSE_DATA_DIR=/data LAKEHOUSE_WEB_DIR=/app/web/dist
EXPOSE 8787
HEALTHCHECK --interval=30s --timeout=3s --start-period=10s CMD curl --fail http://127.0.0.1:8787/api/health || exit 1
ENTRYPOINT ["/app/lakehouse-server"]
