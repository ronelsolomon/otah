#!/usr/bin/env bash
# scripts/pull_models.sh
# Run once after `docker compose up ollama` to download models locally

set -euo pipefail

OLLAMA_URL="${OLLAMA_URL:-http://localhost:11434}"

echo "⏳  Waiting for Ollama …"
until curl -sf "$OLLAMA_URL/api/tags" > /dev/null; do sleep 2; done
echo "✅  Ollama ready"

pull() {
  echo "📦  Pulling $1 …"
  curl -s -X POST "$OLLAMA_URL/api/pull" \
    -H "Content-Type: application/json" \
    -d "{\"name\": \"$1\"}" | jq -r '.status' | tail -1
}

pull "llama3"            # primary chat model  (~4 GB)
pull "llama3"           # fallback model      (~4 GB)
pull "nomic-embed-text"  # embeddings          (~270 MB)

echo ""
echo "✅  All models ready. Available models:"
curl -s "$OLLAMA_URL/api/tags" | jq -r '.models[].name'