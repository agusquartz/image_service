FROM rust:1.100-bookworm AS builder

WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY crates ./crates

ARG IMAGE_SERVICE_FEATURES=images
RUN cargo build --release --locked --package image_service \
    --no-default-features --features "${IMAGE_SERVICE_FEATURES}" \
    && mkdir -p /var/lib/image-service /var/lib/image-storage /run/image-worker \
    && chown 65532:65532 /var/lib/image-service /var/lib/image-storage /run/image-worker

# Export a platform-specific Linux executable for GitHub release assets.
FROM scratch AS binary

COPY --from=builder /app/target/release/image_service /image_service

FROM gcr.io/distroless/cc-debian13:nonroot AS runtime

ARG BUILD_VERSION=dev

LABEL org.opencontainers.image.source="https://github.com/agusquartz/image_service" \
      org.opencontainers.image.title="File Infrastructure Service Core" \
      org.opencontainers.image.description="Self-hosted file infrastructure with configurable processing and storage capabilities" \
      org.opencontainers.image.version="${BUILD_VERSION}"

COPY --from=builder /app/target/release/image_service /image_service
COPY --from=builder --chown=65532:65532 /var/lib/image-service /var/lib/image-service
COPY --from=builder --chown=65532:65532 /var/lib/image-storage /var/lib/image-storage
COPY --from=builder --chown=65532:65532 /run/image-worker /run/image-worker

ENV IMAGE_JOB_DB_PATH=/var/lib/image-service/jobs.sqlite3 \
    IMAGE_STORAGE_ROOT=/var/lib/image-storage

VOLUME ["/var/lib/image-service", "/var/lib/image-storage"]

EXPOSE 3000

ENTRYPOINT ["/image_service"]
