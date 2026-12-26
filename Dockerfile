# sieve CLI image: `docker build -t sieveplate .`
#   docker run --rm -p 7790:7790 -v sieve-data:/data \
#     -e SIEVE_API_TOKEN=... sieveplate run -f /etc/sieve/system.toml --root /data
# Runs as an unprivileged user; data in /data. See docs/deploy.md.
FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p sieveplate-ctl \
 && strip target/release/sieve

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --home /data sieve \
 && mkdir -p /data /etc/sieve && chown sieve /data
COPY --from=build /src/target/release/sieve /usr/local/bin/sieve
COPY examples/api.toml /etc/sieve/system.toml
USER sieve
VOLUME /data
EXPOSE 7790
STOPSIGNAL SIGTERM
# With a certificate the API answers on https:// only. The check never leaves
# the container, so it does not matter whom that certificate names (-k).
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s \
  CMD curl -sf http://127.0.0.1:7790/v1/ready || curl -sfk https://127.0.0.1:7790/v1/ready || exit 1
ENTRYPOINT ["sieve"]
CMD ["run", "-f", "/etc/sieve/system.toml", "--root", "/data"]
