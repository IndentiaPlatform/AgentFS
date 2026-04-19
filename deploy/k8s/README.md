# IndentiaAgentFS on Kubernetes

Reference manifests for a scalable coding-agent stack:

```
┌──────────────────── agent pod ─────────────────────┐       ┌────────────────────────────┐
│ ┌──────────┐   POSIX    ┌───────────────────┐     │       │  Cortex (cortex namespace) │
│ │  agent   │ ─────────► │  agentfs-mount side  │     │       │  /api/ingest/corpus/text   │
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

## Deploy order

```bash
kubectl apply -f redis-stack.yaml
kubectl apply -f agentfs-indexer.yaml       # populate CORTEX_API_KEY from BWS first
kubectl apply -f agent-pod-sample.yaml
```

## Notes

- **Image**: build + push `quay.lvm.local/lvmit/agentfs:latest` from the repo's Containerfile before applying.
- **FUSE**: the mount sidecar requires `/dev/fuse` on the host and the SYS_ADMIN capability.
  For distro-managed clusters (OKD 4.x) add an SCC binding:
  `oc adm policy add-scc-to-user privileged -z <serviceaccount>`.
- **Secrets**: the `agentfs-indexer-secrets` Secret is a placeholder — replace with an
  ExternalSecret or BWS-sourced value in real deployments.
- **Scaling**: the indexer scales horizontally; Redis Stack is currently single-node.
  For HA replace the StatefulSet with a clustered Redis (not covered here).
