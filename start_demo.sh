#!/usr/bin/env bash
set -euo pipefail

app_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
demo_dir="$(mktemp -d "${TMPDIR:-/tmp}/wma-demo.XXXXXX")"
demo_pid=""

cleanup() {
  if [[ -n "$demo_pid" ]]; then
    kill -TERM "$demo_pid" 2>/dev/null || true
    wait "$demo_pid" 2>/dev/null || true
  fi
  rm -rf -- "$demo_dir"
}
trap cleanup EXIT
trap 'exit 0' INT TERM

# 只复制运行代码和页面，演示实例所在目录没有正式数据库、飞书快照或凭据。
mkdir -p "$demo_dir"/{backend,frontend,data}
cp "$app_dir"/backend/*.py "$demo_dir/backend/"
cp "$app_dir"/frontend/{index.html,styles.css,app.js,followup.js} "$demo_dir/frontend/"
printf '%s\n' '{"feishu":{"source_mode":"simulator"},"llm":{"enabled":false}}' > "$demo_dir/config.json"

if [[ "${1:-}" == "--semantic" ]]; then
  export WMA_DEMO_SEMANTIC_CONFIG="$app_dir/config.json"
else
  unset WMA_DEMO_SEMANTIC_CONFIG
fi
cd "$demo_dir"
env -u LLM_BASE_URL -u LLM_API_KEY -u LLM_MODEL -u NTFY_TOPIC_URL \
  WMA_HOST=127.0.0.1 WMA_PORT="${WMA_DEMO_PORT:-18765}" WMA_DB_PATH="$demo_dir/data/demo.sqlite3" \
  WMA_CONFIG_PATH="$demo_dir/config.json" python3 -m backend.server &
demo_pid=$!
wait "$demo_pid"
