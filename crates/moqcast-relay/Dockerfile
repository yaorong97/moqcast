FROM rust:1.88-bookworm AS builder

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY apps/android/native ./apps/android/native
COPY apps/linux ./apps/linux
COPY tools/protocol-schema ./tools/protocol-schema
RUN cargo build --release -p moqcast-relay --bin moqcast-relay-node

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
  && apt-get install -y --no-install-recommends ca-certificates \
  && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/moqcast-relay-node /usr/local/bin/moqcast-relay-node

ENV MOQCAST_RELAY_ADDR=0.0.0.0:4443
ENV MOQCAST_RELAY_STATS_ADDR=0.0.0.0:4444
EXPOSE 4443/udp
EXPOSE 4444/tcp

ENTRYPOINT ["/usr/local/bin/moqcast-relay-node"]
