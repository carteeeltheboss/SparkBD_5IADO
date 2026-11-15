# Official MinIO registries became unavailable in 2026. Build pinned upstream tags instead.
FROM golang:1.24.2-bookworm AS builder

ARG MINIO_VERSION=RELEASE.2025-09-07T16-13-09Z
ARG MC_VERSION=RELEASE.2025-08-13T08-35-41Z

RUN git clone --depth 1 --branch "${MINIO_VERSION}" \
      https://github.com/minio/minio.git /src/minio \
    && git clone --depth 1 --branch "${MC_VERSION}" \
      https://github.com/minio/mc.git /src/mc
RUN cd /src/minio \
    && CGO_ENABLED=0 go build -trimpath -o /out/minio .
RUN cd /src/mc \
    && CGO_ENABLED=0 go build -trimpath -o /out/mc .

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 1000 minio \
    && useradd --system --uid 1000 --gid minio --home-dir /data minio \
    && mkdir -p /data \
    && chown minio:minio /data
COPY --from=builder /out/minio /usr/local/bin/minio
COPY --from=builder /out/mc /usr/local/bin/mc
USER minio
VOLUME ["/data"]
EXPOSE 9000 9001
ENTRYPOINT ["minio"]
CMD ["server", "/data", "--console-address", ":9001"]
