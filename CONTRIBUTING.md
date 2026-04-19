# Contributing to AgentFS

Thanks for contributing to AgentFS.

## Development Setup

1. Install Go 1.25+.
2. Start Redis Stack if you want to work on the mutable mount path.
3. Install FUSE userspace support if you need `agentfs-mount`.

```bash
make build
make build-mount
```

## Tests

Run the default Go test suite before opening a pull request:

```bash
go test ./...
```

Additional useful targets:

```bash
make fuse-test-docker
```

## Pull Requests

- Keep pull requests focused.
- Add or update tests when behavior changes.
- Update public documentation when flags, config, or deployment guidance changes.
- Do not introduce organization-specific infrastructure assumptions into generic examples.

## Design Guidelines

- Keep the hot path independent from Cortex.
- Prefer Redis-backed change-stream consumers for async work.
- Treat file blobs as the byte-exact source of truth.
- Keep FUSE-path allocations and round-trips low.
