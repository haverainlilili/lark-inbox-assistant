#!/usr/bin/env bash
set -euo pipefail

APP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$APP_DIR"

export WMA_HOST="${WMA_HOST:-127.0.0.1}"
export WMA_PORT="${WMA_PORT:-8765}"

# 若存在卡住的旧实例占用端口，先尝试常规停止，未退出则强制清理
OLD_PIDS="$(lsof -iTCP:"$WMA_PORT" -sTCP:LISTEN -t 2>/dev/null || true)"
if [[ -n "$OLD_PIDS" ]]; then
  echo "[工作消息助手] 正在清理端口 $WMA_PORT 上的旧进程 ($OLD_PIDS)..."
  kill $OLD_PIDS >/dev/null 2>&1 || true
  sleep 0.5
  STILL_ALIVE="$(lsof -iTCP:"$WMA_PORT" -sTCP:LISTEN -t 2>/dev/null || true)"
  if [[ -n "$STILL_ALIVE" ]]; then
    kill -9 $STILL_ALIVE >/dev/null 2>&1 || true
    sleep 0.3
  fi
fi

SOURCE_MODE="$(python3 -c 'import json,os; print(json.load(open("config.json")).get("feishu",{}).get("source_mode","simulator") if os.path.isfile("config.json") else "simulator")' 2>/dev/null || echo "simulator")"
SYNC_PID=""
SRV_PID=""

cleanup() {
  trap - EXIT INT TERM
  if [[ -n "$SRV_PID" ]] && kill -0 "$SRV_PID" >/dev/null 2>&1; then
    kill -TERM "$SRV_PID" >/dev/null 2>&1 || true
  fi
  if [[ -n "$SYNC_PID" ]] && kill -0 "$SYNC_PID" >/dev/null 2>&1; then
    kill -TERM "$SYNC_PID" >/dev/null 2>&1 || true
  fi
  sleep 0.3
  [[ -n "$SRV_PID" ]] && kill -9 "$SRV_PID" >/dev/null 2>&1 || true
  [[ -n "$SYNC_PID" ]] && kill -9 "$SYNC_PID" >/dev/null 2>&1 || true
  exit 0
}
trap cleanup EXIT INT TERM

if [[ "$SOURCE_MODE" == "lark_cli" ]]; then
  bash "$APP_DIR/sync_feishu.sh" watch &
  SYNC_PID="$!"
fi

echo "=========================================================="
echo "  工作消息助手 ($SOURCE_MODE) -> http://$WMA_HOST:$WMA_PORT"
echo "  按 Ctrl+C 立即停止"
echo "=========================================================="

python3 -m backend.server &
SRV_PID="$!"
wait "$SRV_PID"
