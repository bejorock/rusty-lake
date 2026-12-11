# syntax=docker/dockerfile:1
FROM rust:1.99.1-slim-trixie AS build
ARG CARGO_BUILD_JOBS=2
# Lance imports standard .proto files provided by libprotobuf-dev on Debian.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates build-essential cmake git libprotobuf-dev pkg-config protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
ENV CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_STRIP=symbols
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked --jobs "$CARGO_BUILD_JOBS" \
        -p server -p scheduler -p executor -p client-cli \
    && install -D -t /out target/release/server target/release/scheduler \
        target/release/executor target/release/client-cli

FROM debian:trixie-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libgcc-s1 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 1200 lake \
    && useradd --uid 1200 --gid lake --home-dir /home/lake --create-home lake \
    && install -d -o lake -g lake -m 0750 /var/lib/rusty-lake/warehouse /var/lib/rusty-lake/control \
    && install -d -o lake -g lake -m 0700 /tmp/ballista
COPY --from=build /out/ /usr/local/bin/
WORKDIR /home/lake
USER 1200:1200
CMD ["server", "--help"]
