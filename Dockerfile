# Multi-stage: compila estático con musl y empaqueta un contenedor mínimo.
FROM rust:1.100 AS builder
WORKDIR /build
# protoc para prost-build (metroproto) y musl-tools (enlazador musl-gcc).
RUN apt-get update \
    && apt-get install -y --no-install-recommends protobuf-compiler musl-tools \
    && rm -rf /var/lib/apt/lists/*
COPY . .
# rust-toolchain.toml fija la toolchain exacta "1.100.0": el target musl hay
# que añadirlo DESPUÉS del COPY, sobre esa toolchain. Si se añade antes, el
# target cae en la toolchain default de la imagen y rustup luego auto-instala
# la 1.100.0 del proyecto sin él (error E0463 "can't find crate for core").
RUN rustup target add x86_64-unknown-linux-musl \
    && cargo build --release --target x86_64-unknown-linux-musl

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /data
COPY --from=builder /build/target/x86_64-unknown-linux-musl/release/metrolist-bridge /usr/local/bin/metrolist-bridge
# Render/Railway inyectan PORT en runtime (anula este ENV); el estado redb
# vive en /data (disco persistente).
ENV PORT=8080 DATABASE_FILE=/data/metroserver.db
EXPOSE 8080
# Forma shell: ${PORT} se expande en runtime con el valor real de la
# plataforma, no con el 8080 del ENV de build.
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s \
  CMD curl -fsS "http://127.0.0.1:${PORT:-8080}/healthz" || exit 1
ENTRYPOINT ["/usr/local/bin/metrolist-bridge"]
