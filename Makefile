.PHONY: build build-vkfs build-admin build-indexer build-mount install test test-redis test-integration-redis test-unit test-integration test-short vet clean

# -------- Build targets --------

build: build-vkfs build-admin build-indexer

build-vkfs:
	go build -o bin/vkfs ./cmd/vkfs

build-admin:
	go build -o bin/vkfs-admin ./cmd/vkfs-admin

build-indexer:
	go build -o bin/vkfs-indexer ./cmd/vkfs-indexer

# build-mount requires a FUSE userspace library:
#   macOS: brew install --cask macfuse   (or fuse-t: brew tap macos-fuse-t/cask && brew install --cask fuse-t)
#   Linux: apt install libfuse-dev / dnf install fuse3-devel
build-mount:
	go build -tags=fuse -o bin/vkfs-mount ./cmd/vkfs-mount

# Build + smoke-test the FUSE mount inside a Linux container.
# Requires Docker. Useful on macOS if you don't want to install macFUSE/FUSE-T.
fuse-test-docker:
	docker build -t vkfs-dev-fuse -f scripts/dev-fuse.Dockerfile .
	docker run --rm --cap-add SYS_ADMIN --device /dev/fuse \
	  -v "$$PWD":/src -w /src vkfs-dev-fuse \
	  bash -c 'redis-server --daemonize yes && sleep 1 && make build build-mount && ./scripts/fuse-smoke.sh /tmp/vkfs-smoke'

# -------- Install --------

install:
	go install ./cmd/vkfs
	go install ./cmd/vkfs-admin
	go install ./cmd/vkfs-indexer

install-mount:
	go install -tags=fuse ./cmd/vkfs-mount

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
# or set VKFS_TEST_REDIS_ADDR to your own Redis Stack address.
test-integration-redis:
	go test -tags=integration ./pkg/vectorstore/ -run TestRedisIntegration -v

test-short:
	go test ./... -short -v

# -------- Code quality --------

vet:
	go vet ./...

clean:
	rm -rf bin/
