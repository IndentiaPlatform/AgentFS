#!/bin/bash
# AgentFS + Claude Agent Demo
#
# Demonstrates Claude CLI using AgentFS as a Unix-like tool.
# Claude calls `agentfs ls`, `agentfs cat`, `agentfs grep`, `agentfs search` to answer questions.
#
# Usage:
#   bash examples/claude_agent_demo/run.sh "How do I deploy AgentFS?"
#   bash examples/claude_agent_demo/run.sh              # default question
#
# Prerequisites: Claude CLI + SILICONFLOW_API_KEY

set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
DEMO_DIR="$PROJECT_DIR/.demo_agent"

QUESTION="${1:-How do I deploy AgentFS to production?}"

echo "=== AgentFS + Claude Agent Demo ==="
echo ""

# --- Setup ---
echo "[1/3] Building..."
mkdir -p "$DEMO_DIR"
cd "$PROJECT_DIR"

# Build binaries
go build -o "$DEMO_DIR/vkfs_bin" ./cmd/agentfs 2>/dev/null
go build -o "$DEMO_DIR/agentfs-admin" ./cmd/agentfs-admin 2>/dev/null

# Config
cat > "$DEMO_DIR/config.yaml" <<YAML
vectorstore:
  backend: sqlite
  sqlite:
    path: "$DEMO_DIR/agentfs.db"

embedding:
  provider: siliconflow
  siliconflow:
    api_key: "${SILICONFLOW_API_KEY}"
    model: "BAAI/bge-m3"
YAML

# Remove old DB
rm -f "$DEMO_DIR/agentfs.db"

# Init + Ingest
AGENTFS_CONFIG="$DEMO_DIR/config.yaml" "$DEMO_DIR/agentfs-admin" init 2>&1 | sed 's/^/  /'
AGENTFS_CONFIG="$DEMO_DIR/config.yaml" "$DEMO_DIR/agentfs" ingest "$PROJECT_DIR/examples/sample_data" /docs 2>&1 | sed 's/^/  /'
echo ""

echo "[2/3] Knowledge base ready:"
AGENTFS_CONFIG="$DEMO_DIR/config.yaml" "$DEMO_DIR/agentfs" ls /docs 2>&1 | sed 's/^/  /'
echo ""

# --- Create wrapper that Claude can call directly ---
cat > "$DEMO_DIR/agentfs" <<'WRAPPER'
#!/bin/bash
# AgentFS wrapper - runs agentfs with demo config
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
export AGENTFS_CONFIG="$SCRIPT_DIR/config.yaml"
exec "$SCRIPT_DIR/vkfs_bin" "$@"
WRAPPER

# Keep the compiled binary as vkfs_bin and expose a thin wrapper as agentfs
chmod +x "$DEMO_DIR/vkfs_bin" "$DEMO_DIR/agentfs"

echo "[3/3] Launching Claude..."
echo "  Question: $QUESTION"
echo "  ──────────────────────────────────────────────"
echo ""

cd "$DEMO_DIR"

claude --print \
  --append-system-prompt "$(cat "$SCRIPT_DIR/system_prompt.md")" \
  "$QUESTION" 2>/dev/null || {
    echo ""
    echo "  Claude CLI not available. Install: https://docs.anthropic.com/en/docs/claude-cli"
    echo ""
    echo "  Try manually:"
    echo "    ./agentfs ls /docs"
    echo "    ./agentfs cat /docs/faq.md"
    echo "    ./agentfs search 'deployment' /docs"
}

echo ""
echo "  ──────────────────────────────────────────────"
echo ""
echo "Cleanup: rm -rf $DEMO_DIR"
echo ""
echo "More questions:"
echo "  bash examples/claude_agent_demo/run.sh \"What embedding models are supported?\""
echo "  bash examples/claude_agent_demo/run.sh \"如何配置中文环境？\""
