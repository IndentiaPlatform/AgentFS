.PHONY: build build-main build-admin build-indexer build-janitor build-mount install test test-redis test-integration-redis test-unit test-integration test-short vet clean

# -------- Build targets --------

build: build-main build-admin build-indexer build-janitor

build-main:
	go build -o bin/agentfs ./cmd/agentfs

build-admin:
	go build -o bin/agentfs-admin ./cmd/agentfs-admin

build-indexer:
	go build -o bin/agentfs-indexer ./cmd/agentfs-indexer

build-janitor:
	go build -o bin/agentfs-janitor ./cmd/agentfs-janitor

# build-mount requires a FUSE userspace library:
#   macOS: brew install --cask macfuse   (or fuse-t: brew tap macos-fuse-t/cask && brew install --cask fuse-t)
#   Linux: apt install libfuse-dev / dnf install fuse3-devel
build-mount:
	go build -tags=fuse -o bin/agentfs-mount ./cmd/agentfs-mount

# Build + smoke-test the FUSE mount inside a Linux container.
# Requires Docker. Useful on macOS if you don't want to install macFUSE/FUSE-T.
fuse-test-docker:
	docker build -t agentfs-dev-fuse -f scripts/dev-fuse.Dockerfile .
	docker run --rm --cap-add SYS_ADMIN --device /dev/fuse \
	  -v "$$PWD":/src -w /src agentfs-dev-fuse \
	  bash -c 'redis-server --daemonize yes && sleep 1 && make build build-mount && ./scripts/fuse-smoke.sh /tmp/agentfs-smoke'

# -------- Install --------

install:
	go install ./cmd/agentfs
	go install ./cmd/agentfs-admin
	go install ./cmd/agentfs-indexer
	go install ./cmd/agentfs-janitor

install-mount:
	go install -tags=fuse ./cmd/agentfs-mount

# -------- Tests --------

test:
	go test ./pkg/... ./internal/... -v

test-unit:
	go test ./tests/unit/... -v

test-integration:
	go test ./tests/integration/... -v

# Runs the miniredis-based Redis adapter unit tests only.
test-redis:
	go test ./pkg/vectorstore/ -run TestRedis -v

# Runs the Redis-Stack integration tests. Requires:
#   docker run --rm -d -p 6389:6379 redis/redis-stack-server:latest
# or set AGENTFS_TEST_REDIS_ADDR to your own Redis Stack address.
test-integration-redis:
	go test -tags=integration ./pkg/vectorstore/ -run TestRedisIntegration -v

test-short:
	go test ./... -short -v

# -------- Code quality --------

vet:
	go vet ./...

clean:
	rm -rf bin/
