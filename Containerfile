# Multi-stage build for VKFS.
#
# Stages:
#   builder   — compiles the non-FUSE binaries (vkfs, vkfs-admin, vkfs-indexer)
#   runtime   — slim runtime image with the three non-FUSE binaries
#   mount     — separate image that adds vkfs-mount (requires fuse3 headers at build time, libfuse3 at runtime)
#
# Build examples:
#   buildah bud --target runtime -t quay.lvm.local/lvmit/vkfs:latest .
#   buildah bud --target mount   -t quay.lvm.local/lvmit/vkfs-mount:latest .

ARG GO_VERSION=1.26

# -------- builder (non-FUSE) --------
FROM docker.io/library/golang:${GO_VERSION} AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ENV CGO_ENABLED=0
RUN go build -trimpath -ldflags='-s -w' -o /out/vkfs         ./cmd/vkfs
RUN go build -trimpath -ldflags='-s -w' -o /out/vkfs-admin   ./cmd/vkfs-admin
RUN go build -trimpath -ldflags='-s -w' -o /out/vkfs-indexer ./cmd/vkfs-indexer

# -------- runtime (non-FUSE) --------
FROM gcr.io/distroless/static-debian12 AS runtime
COPY --from=builder /out/vkfs         /usr/local/bin/vkfs
COPY --from=builder /out/vkfs-admin   /usr/local/bin/vkfs-admin
COPY --from=builder /out/vkfs-indexer /usr/local/bin/vkfs-indexer
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/vkfs-indexer"]

# -------- mount-builder (with FUSE) --------
FROM docker.io/library/golang:${GO_VERSION} AS mount-builder
RUN apt-get update && apt-get install -y --no-install-recommends \
      libfuse3-dev pkg-config \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ENV CGO_ENABLED=1
RUN go build -tags=fuse -trimpath -ldflags='-s -w' -o /out/vkfs-mount ./cmd/vkfs-mount

# -------- mount runtime --------
FROM docker.io/library/debian:bookworm-slim AS mount
RUN apt-get update && apt-get install -y --no-install-recommends \
      fuse3 libfuse3-3 ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=mount-builder /out/vkfs-mount /usr/local/bin/vkfs-mount
# /dev/fuse must be present at runtime; the container needs CAP_SYS_ADMIN.
ENTRYPOINT ["/usr/local/bin/vkfs-mount"]
