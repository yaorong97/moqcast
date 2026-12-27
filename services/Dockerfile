# syntax=docker/dockerfile:1
FROM rust:1.88-bookworm AS builder
WORKDIR /app
ARG TARGETARCH

# Refresh workspace timestamps inside the temporary mount when switching revisions.
RUN --mount=type=bind,target=.,rw \
    --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,id=moqcast-server-${TARGETARCH},target=/app/target,sharing=locked \
    find crates services -name '*.rs' -exec touch {} + \
  && cargo build --locked --release -p moqcast-relay -p moqcast-signaling \
  && mkdir /out \
  && cp target/release/moqcast-relay-node target/release/moqcast-signaling-server /out/

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
  && apt-get install -y --no-install-recommends ca-certificates \
  && rm -rf /var/lib/apt/lists/*

FROM runtime AS relay
COPY --from=builder /out/moqcast-relay-node /usr/local/bin/
EXPOSE 4443/udp 4444/tcp
ENTRYPOINT ["/usr/local/bin/moqcast-relay-node"]

FROM runtime AS signaling
COPY --from=builder /out/moqcast-signaling-server /usr/local/bin/
EXPOSE 8080/tcp
ENTRYPOINT ["/usr/local/bin/moqcast-signaling-server"]
