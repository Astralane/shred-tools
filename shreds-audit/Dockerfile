FROM rust:1.97.1-trixie AS build

RUN apt-get update \
    && apt-get install -y --no-install-recommends clang libclang-dev cmake \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY deshred deshred
COPY proto proto
COPY shreds-audit shreds-audit

WORKDIR /src/shreds-audit
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/shreds-audit/target \
    cargo build --release --locked \
    && cp target/release/shred-audit /usr/local/bin/shred-audit

FROM debian:trixie-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates iputils-ping \
    && rm -rf /var/lib/apt/lists/*

COPY --from=build /usr/local/bin/shred-audit /usr/local/bin/shred-audit

RUN /usr/local/bin/shred-audit --version

ENTRYPOINT ["/usr/local/bin/shred-audit"]
CMD ["--config", "/etc/shred-audit/config.yaml", "--export", "both", "--dump-shreds", "--dump-txns", "--no-tui"]
