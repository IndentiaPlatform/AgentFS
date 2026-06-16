# Multi-stage build for Indentia AgentFS.
#
# Stages:
#   builder   — compiles the non-FUSE binaries (agentfs, agentfs-admin, agentfs-indexer)
#   runtime   — slim runtime image with the three non-FUSE binaries
#   mount     — separate image that adds agentfs-mount (requires libfuse2 headers at build time, libfuse2 at runtime)
#
# Build examples:
#   docker build --target runtime -t ghcr.io/indentiaplatform/agentfs:latest .
#   docker build --target mount   -t ghcr.io/indentiaplatform/agentfs-mount:latest .

ARG GO_VERSION=1.26

# -------- builder (non-FUSE) --------
FROM quay.lvm.local/lvmit/golang:${GO_VERSION} AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ENV CGO_ENABLED=0
RUN go build -trimpath -ldflags='-s -w' -o /out/agentfs         ./cmd/agentfs
RUN go build -trimpath -ldflags='-s -w' -o /out/agentfs-admin   ./cmd/agentfs-admin
RUN go build -trimpath -ldflags='-s -w' -o /out/agentfs-indexer ./cmd/agentfs-indexer

# -------- runtime (non-FUSE) --------
FROM quay.lvm.local/lvmit/distroless-static-debian12:latest AS runtime
COPY --from=builder /out/agentfs         /usr/local/bin/agentfs
COPY --from=builder /out/agentfs-admin   /usr/local/bin/agentfs-admin
COPY --from=builder /out/agentfs-indexer /usr/local/bin/agentfs-indexer
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/agentfs-indexer"]

# -------- mount-builder (with FUSE) --------
FROM quay.lvm.local/lvmit/golang:${GO_VERSION} AS mount-builder
# cgofuse v1.6 linkt standaard tegen libfuse2 (fuse.h op top-level path).
# libfuse3 zou -I/usr/include/fuse3 + -lfuse3 vereisen; houden bij fuse2
# om consistent te blijven met de runtime libfuse2 image.
RUN apt-get update && apt-get install -y --no-install-recommends \
      libfuse-dev pkg-config \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ENV CGO_ENABLED=1
RUN go build -tags=fuse -trimpath -ldflags='-s -w' -o /out/agentfs-mount ./cmd/agentfs-mount

# -------- mount runtime --------
FROM quay.lvm.local/lvmit/debian:bookworm-slim AS mount
RUN apt-get update && apt-get install -y --no-install-recommends \
      fuse libfuse2 ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=mount-builder /out/agentfs-mount /usr/local/bin/agentfs-mount
# /dev/fuse must be present at runtime; the container needs CAP_SYS_ADMIN.
ENTRYPOINT ["/usr/local/bin/agentfs-mount"]
