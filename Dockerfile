# syntax=docker/dockerfile:1.7

ARG RUST_CHEF_IMAGE=lukemathwalker/cargo-chef:latest-rust-1.100-bookworm

FROM ${RUST_CHEF_IMAGE} AS chef
WORKDIR /app
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt,sharing=locked \
    apt-get update && \
    apt-get install -y --no-install-recommends musl-tools protobuf-compiler libprotobuf-dev && \
    rustup target add x86_64-unknown-linux-musl && \
    rustup component add clippy rustfmt && \
    rm -rf /var/lib/apt/lists/*

FROM chef AS planner
COPY Cargo.toml ./
COPY .cargo ./.cargo
COPY crates ./crates
COPY benches ./benches
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS test
COPY --from=planner /app/recipe.json recipe.json
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    cargo chef cook --tests --benches --recipe-path recipe.json
COPY Cargo.toml ./
COPY .cargo ./.cargo
COPY crates ./crates
COPY benches ./benches
COPY scripts ./scripts
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    cargo fmt --all -- --check && \
    bash scripts/check_boundaries.sh && \
    cargo clippy --workspace --all-targets -- -D warnings && \
    cargo test --workspace && \
    RUSTFLAGS="--cfg loom" cargo test -p spleen-engine --lib --release loom_

FROM chef AS bench
COPY --from=planner /app/recipe.json recipe.json
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    cargo chef cook --release --benches --recipe-path recipe.json
COPY Cargo.toml ./
COPY .cargo ./.cargo
COPY crates ./crates
COPY benches ./benches
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    cargo bench -p spleen-benches --no-run && \
    cargo build --release -p spleen-benches --bin phase1_gate --bin loadgen --bin phase34_bench && \
    cp /app/target/release/phase1_gate /app/phase1_gate && \
    cp /app/target/release/loadgen /app/loadgen && \
    cp /app/target/release/phase34_bench /app/phase34_bench && \
    ENGINE_BENCH="$(find /app/target/release -type f -executable -name 'engine_bench-*' | head -n 1)" && \
    CLUSTER_BENCH="$(find /app/target/release -type f -executable -name 'cluster_bench-*' | head -n 1)" && \
    test -n "${ENGINE_BENCH}" && test -n "${CLUSTER_BENCH}" && \
    cp "${ENGINE_BENCH}" /app/engine_bench && \
    cp "${CLUSTER_BENCH}" /app/cluster_bench
CMD ["bash", "-euo", "pipefail", "-c", "/app/phase1_gate && /app/engine_bench --bench && /app/cluster_bench --bench"]

FROM chef AS builder
COPY --from=planner /app/recipe.json recipe.json
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    cargo chef cook --release --target x86_64-unknown-linux-musl --recipe-path recipe.json
COPY Cargo.toml ./
COPY .cargo ./.cargo
COPY crates ./crates
COPY benches ./benches
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    cargo build --release --target x86_64-unknown-linux-musl -p spleen-server --bin spleen && \
    cp target/x86_64-unknown-linux-musl/release/spleen /app/spleen && \
    (ldd /app/spleen 2>&1 | grep -qiE 'not a dynamic executable|statically linked' || (echo "ERROR: binary is not statically linked" && exit 1))

FROM scratch AS runtime
COPY --from=builder /app/spleen /spleen
USER 65532:65532
ENTRYPOINT ["/spleen"]
