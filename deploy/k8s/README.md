# AgentFS on Kubernetes

Reference manifests for a public, generic Kubernetes deployment:

```
┌──────────────────── agent pod ─────────────────────┐       ┌────────────────────────────┐
│ ┌──────────┐   POSIX    ┌───────────────────┐     │       │  Cortex deployment          │
│ │  agent   │ ─────────► │  agentfs-mount    │     │       │  /api/ingest/corpus/text    │
│ └──────────┘            └─────────┬─────────┘     │       │  MCP: search_codebase, ... │
│                                   ▼               │       └──────────────▲─────────────┘
│                          Redis 6379 ◄──┐          │                      │
└────────────────────────────────────────┼──────────┘                      │
                                         │                                 │
                         ┌───────────────┼───────────────┐                 │
                         │               ▼               │                 │
                         │       Redis Stack STS          │                 │
                         │       (agentfs namespace)         │                 │
                         │               │                │                 │
                         │               ▼                │                 │
                         │      agentfs-indexer Deployment ──┼─────────────────┘
                         │      (consumer-group, 2+ replicas)
                         └────────────────────────────────┘
```

## Suggested Order

```bash
kubectl create namespace agentfs
kubectl apply -f redis-stack.yaml
kubectl apply -f agentfs-indexer.yaml
kubectl apply -f agent-pod-sample.yaml
```

## Notes

- **Images**: build and push public images before applying the manifests.
  The sample manifests use:
  - `ghcr.io/indentiaplatform/agentfs:latest`
  - `ghcr.io/indentiaplatform/agentfs-mount:latest`
- **FUSE**: the mount sidecar requires `/dev/fuse` on the host and the SYS_ADMIN capability.
  For distro-managed clusters (OKD 4.x) add an SCC binding:
  `oc adm policy add-scc-to-user privileged -z <serviceaccount>`.
- **Secrets**: the `agentfs-indexer-secrets` Secret is a placeholder. Replace it with
  your preferred secret-management workflow.
- **Scaling**: the indexer scales horizontally; Redis Stack is currently single-node.
  For HA replace the StatefulSet with a clustered Redis (not covered here).
