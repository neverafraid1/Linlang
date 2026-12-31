# syntax=docker/dockerfile:1

# Reusable Debian Trixie Rust toolchain image for CI release/prepare builds.
# Cached per Rust version and recipe hash on GHCR so server compilation skips
# repeated `apt-get install` and runs directly as the host UID without `chown -R`.
ARG RUST_VERSION=1.101.0
FROM rust:${RUST_VERSION}-slim-trixie

RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config \
    libclang-dev \
    clang \
    mold \
    cmake \
    make \
    && rm -rf /var/lib/apt/lists/*
