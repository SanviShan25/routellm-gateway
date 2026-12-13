# syntax=docker/dockerfile:1.7
# One image, three binaries: routellm-gateway, mock-llm, bench.
FROM rust:1.97-slim-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake pkg-config && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked --bins \
 && mkdir -p /out \
 && cp target/release/routellm-gateway target/release/mock-llm target/release/bench /out/

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 routellm
COPY --from=build /out/ /usr/local/bin/
COPY config/ /etc/routellm/
COPY bench/workload.jsonl /etc/routellm/bench/workload.jsonl
USER routellm
EXPOSE 8080
HEALTHCHECK --interval=5s --timeout=2s --retries=20 CMD curl -fsS http://127.0.0.1:8080/healthz || exit 1
ENTRYPOINT ["routellm-gateway"]
CMD ["/etc/routellm/gateway.docker.yaml"]
