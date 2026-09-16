FROM rust:1.88-bookworm AS builder

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY apps/android/native ./apps/android/native
COPY apps/linux ./apps/linux
COPY tools/protocol-schema ./tools/protocol-schema
RUN cargo build --release -p moqcast-signaling --bin moqcast-signaling-server

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
  && apt-get install -y --no-install-recommends ca-certificates \
  && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/moqcast-signaling-server /usr/local/bin/moqcast-signaling-server

ENV MOQCAST_SIGNALING_ADDR=0.0.0.0:8080
EXPOSE 8080/tcp

ENTRYPOINT ["/usr/local/bin/moqcast-signaling-server"]
