# The same Debian version as below, so that the binary finds the libraries it was built with.
FROM rust:1.100-trixie AS build
WORKDIR /build
COPY . .
RUN cargo build --release --locked --bins

FROM debian:trixie-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl libssl3t64 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin tortoise \
    && install -d -o tortoise -g tortoise /data
COPY --from=build /build/target/release/server /usr/local/bin/tortoise-server
COPY --from=build /build/target/release/tortoise /usr/local/bin/tortoise
USER 10001
ENV TORTOISE_ADDR=0.0.0.0:8089 TORTOISE_MONITORING_ADDR=0.0.0.0:8088 TORTOISE_DATA_DIR=/data
VOLUME /data
EXPOSE 8088 8089
# The certificate isn't checked, because it is for the public name and not for 127.0.0.1.
HEALTHCHECK --interval=10s --timeout=3s --start-period=30s \
    CMD curl -fsSk "http${TORTOISE_TLS_CERT:+s}://127.0.0.1:${TORTOISE_MONITORING_ADDR##*:}/health" || exit 1
CMD ["tortoise-server"]
