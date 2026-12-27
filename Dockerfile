FROM mwader/static-ffmpeg:7.1.1 AS ffmpeg

FROM rust:1.100.1-bookworm AS builder
WORKDIR /build
COPY rust-toolchain.toml Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates tar \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home --shell /usr/sbin/nologin app \
    && mkdir -p /data /media /backups \
    && chown -R 10001:10001 /data /media /backups
COPY --from=ffmpeg /ffprobe /usr/local/bin/ffprobe
COPY --from=builder /build/target/release/threads-multi-account-manager /usr/local/bin/threads-multi-account-manager
USER 10001:10001
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD ["/usr/local/bin/threads-multi-account-manager", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/threads-multi-account-manager"]
CMD ["serve"]
