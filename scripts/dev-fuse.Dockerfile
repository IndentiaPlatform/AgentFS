# Linux dev image for building + smoke-testing agentfs-mount.
#
# Build:  docker build -t agentfs-dev-fuse -f scripts/dev-fuse.Dockerfile .
# Run:    docker run --rm -it --cap-add SYS_ADMIN --device /dev/fuse \
#           -v "$PWD":/src -w /src agentfs-dev-fuse bash
#
# Inside the container:
#   redis-server --daemonize yes
#   make build-mount
#   ./scripts/fuse-smoke.sh /tmp/agentfs-smoke
FROM docker.io/library/golang:1.26

RUN apt-get update && apt-get install -y --no-install-recommends \
      fuse libfuse-dev fuse3 libfuse3-dev pkg-config git redis-tools redis-server \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
