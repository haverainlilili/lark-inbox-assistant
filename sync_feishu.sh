#!/usr/bin/env bash
set -euo pipefail

APP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$APP_DIR"

SPOOL_DIR="$APP_DIR/data/lark_spool"
mkdir -p "$SPOOL_DIR"

if ! command -v lark-cli >/dev/null 2>&1; then
  echo "[飞书接入] 未检测到 lark-cli，请先执行: npm install -g @larksuite/cli"
  exit 1
fi

run_lark() {
  LARKSUITE_CLI_NO_UPDATE_NOTIFIER=1 LARKSUITE_CLI_NO_SKILLS_NOTIFIER=1 env -u HERMES_HOME lark-cli "$@"
}

pull_once() {
  # 0. 缓存当前登录用户身份信息（用于精准识别被 @自己 与过滤本人发出的消息）
  if [[ ! -s "$SPOOL_DIR/_me.json" ]]; then
    run_lark auth status --json > "$SPOOL_DIR/_me.json.tmp" 2>/dev/null && mv "$SPOOL_DIR/_me.json.tmp" "$SPOOL_DIR/_me.json" || rm -f "$SPOOL_DIR/_me.json.tmp"
  fi

  # 1. 拉取最近活跃群聊与单聊（不传 --exclude-muted 以包含免打扰群，支持自动翻 2 页共 200 个会话）
  if run_lark im +chat-list --as user --types p2p,group --sort active_time --page-size 100 --format json > "$SPOOL_DIR/_chats_p1.tmp" 2>/dev/null && [[ -s "$SPOOL_DIR/_chats_p1.tmp" ]]; then
    P2_TOKEN="$(python3 -c 'import json; d=json.load(open("data/lark_spool/_chats_p1.tmp")).get("data",{}); print(d.get("page_token","") if d.get("has_more") else "")' 2>/dev/null || true)"
    if [[ -n "$P2_TOKEN" ]] && run_lark im +chat-list --as user --types p2p,group --sort active_time --page-size 100 --page-token "$P2_TOKEN" --format json > "$SPOOL_DIR/_chats_p2.tmp" 2>/dev/null && [[ -s "$SPOOL_DIR/_chats_p2.tmp" ]]; then
      python3 - <<'PY'
import json
p1 = json.load(open("data/lark_spool/_chats_p1.tmp", "r", encoding="utf-8"))
p2 = json.load(open("data/lark_spool/_chats_p2.tmp", "r", encoding="utf-8"))
c1 = (p1.get("data") or {}).get("chats") or []
c2 = (p2.get("data") or {}).get("chats") or []
seen, merged = set(), []
for c in c1 + c2:
    cid = c.get("chat_id")
    if cid and cid not in seen:
        seen.add(cid)
        merged.append(c)
p1.setdefault("data", {})["chats"] = merged
with open("data/lark_spool/_chats.json.tmp", "w", encoding="utf-8") as f:
    json.dump(p1, f, ensure_ascii=False)
PY
      mv "$SPOOL_DIR/_chats.json.tmp" "$SPOOL_DIR/_chats.json"
    else
      mv "$SPOOL_DIR/_chats_p1.tmp" "$SPOOL_DIR/_chats.json"
    fi
  fi
  rm -f "$SPOOL_DIR/_chats_p1.tmp" "$SPOOL_DIR/_chats_p2.tmp" "$SPOOL_DIR/_chats.json.tmp"

  [[ -f "$SPOOL_DIR/_chats.json" ]] || return 0

  # 2. 优先同步全部群聊 + 活跃同事私聊
  CIDS="$(python3 - <<'PY'
import json, os, time
cfg = json.load(open("config.json", "r", encoding="utf-8"))
wanted = [x.strip() for x in (cfg.get("feishu", {}).get("sync_chat_ids") or []) if x.strip()]
raw = json.load(open("data/lark_spool/_chats.json", "r", encoding="utf-8"))
data_blk = raw.get("data") if isinstance(raw.get("data"), dict) else raw
items = data_blk.get("chats") or data_blk.get("items") or []

if wanted:
    picked = wanted
else:
    groups = [it["chat_id"] for it in items if it.get("chat_id") and (it.get("chat_mode") or "group") != "p2p"]
    p2ps = [it["chat_id"] for it in items if it.get("chat_id") and it.get("chat_mode") == "p2p" and it.get("p2p_target_type") != "bot"]
    all_candidates = groups[:40] + p2ps[:20]
    unsynced = [cid for cid in all_candidates if not os.path.isfile(f"data/lark_spool/{cid}.json")]
    active_head = [cid for cid in (groups[:15] + p2ps[:10]) if cid not in unsynced]
    rest = [cid for cid in all_candidates if cid not in unsynced and cid not in active_head]
    slot = int(time.time() // 4) % max(1, (len(rest) + 4) // 5)
    rotating = rest[slot * 5 : (slot + 1) * 5]
    picked = unsynced + active_head + rotating
    # Prioritize source chats for enabled follow-ups, including quieter groups.
    import sqlite3
    try:
        with sqlite3.connect("file:data/wma.sqlite3?mode=ro", uri=True) as db:
            active = [r[0] for r in db.execute(
                "SELECT DISTINCT source FROM followups WHERE status IN ('waiting','review') AND environment='lark_cli'"
            )]
        picked = list(dict.fromkeys([cid for cid in active if cid in {it.get("chat_id") for it in items}] + picked))
    except sqlite3.OperationalError:
        pass
print(" ".join(picked))
PY
)"

  for CID in $CIDS; do
    FETCHED=0
    if run_lark im +chat-messages-list --as user --no-reactions --chat-id "$CID" --page-size 25 --format json > "$SPOOL_DIR/${CID}.raw.tmp" 2>/dev/null && [[ -s "$SPOOL_DIR/${CID}.raw.tmp" ]]; then
      FETCHED=1
    elif run_lark api GET /open-apis/im/v1/messages --as user --params "{\"container_id_type\":\"chat\",\"container_id\":\"$CID\",\"sort_type\":\"ByCreateTimeDesc\",\"page_size\":25}" > "$SPOOL_DIR/${CID}.raw.tmp" 2>/dev/null && [[ -s "$SPOOL_DIR/${CID}.raw.tmp" ]]; then
      FETCHED=1
    fi

    if [[ "$FETCHED" -eq 1 ]]; then
      python3 - "$CID" "$SPOOL_DIR/${CID}.raw.tmp" "$SPOOL_DIR/${CID}.json" <<'PY'
import json, os, sys
cid, src, dst = sys.argv[1], sys.argv[2], sys.argv[3]
payload = json.load(open(src, "r", encoding="utf-8"))
if isinstance(payload, dict):
    payload["chat_id"] = cid
else:
    payload = {"chat_id": cid, "items": payload}
with open(dst + ".next", "w", encoding="utf-8") as f:
    json.dump(payload, f, ensure_ascii=False)
os.replace(dst + ".next", dst)
PY
    fi
    rm -f "$SPOOL_DIR/${CID}.raw.tmp"
  done
}

sync_to_bitable() {
  META_FILE="$APP_DIR/data/bitable_meta.json"
  if [[ ! -s "$META_FILE" ]]; then
    echo "[多维表格] 正在检查飞书多维表格权限并为你自动创建《工作消息助手》原生看板..."
    if ! run_lark base +base-create --as user --name "工作消息助手 · 实时看板" --time-zone Asia/Shanghai --table-name "重点提醒" --fields '[{"name":"重点内容","type":"text"},{"name":"类型","type":"select","options":[{"name":"私聊"},{"name":"@我"},{"name":"关注同事"},{"name":"任务异动"}]},{"name":"来自会话","type":"text"},{"name":"时间","type":"text"},{"name":"直达飞书会话","type":"url"}]' > "$APP_DIR/data/_base_init.json" 2>/dev/null; then
      echo "[授权] 需要补充一次飞书多维表格写入权限 (bitable:app)..."
      run_lark auth login --scope "bitable:app offline_access"
      run_lark base +base-create --as user --name "工作消息助手 · 实时看板" --time-zone Asia/Shanghai --table-name "重点提醒" --fields '[{"name":"重点内容","type":"text"},{"name":"类型","type":"select","options":[{"name":"私聊"},{"name":"@我"},{"name":"关注同事"},{"name":"任务异动"}]},{"name":"来自会话","type":"text"},{"name":"时间","type":"text"},{"name":"直达飞书会话","type":"url"}]' > "$APP_DIR/data/_base_init.json"
    fi

    BASE_TOKEN="$(python3 -c 'import json; d=json.load(open("data/_base_init.json")).get("data",{}); print(d.get("app_token") or d.get("base_token") or (d.get("app") or {}).get("app_token") or "")')"
    BASE_URL="$(python3 -c 'import json; d=json.load(open("data/_base_init.json")).get("data",{}); print(d.get("url") or (d.get("app") or {}).get("url") or "")')"

    run_lark base +table-create --as user --base-token "$BASE_TOKEN" --name "群聊24h重点" --fields '[{"name":"重点事项","type":"text"},{"name":"所属群聊","type":"text"},{"name":"类别","type":"select","options":[{"name":"待办"},{"name":"结论"}]},{"name":"一句话说明","type":"text"},{"name":"更新时间","type":"text"},{"name":"直达群聊","type":"url"}]' > "$APP_DIR/data/_tbl2_init.json"

    python3 - "$BASE_TOKEN" "$BASE_URL" <<'PY'
import json, sys
token, url = sys.argv[1], sys.argv[2]
with open("data/bitable_meta.json", "w", encoding="utf-8") as f:
    json.dump({"base_token": token, "url": url}, f, ensure_ascii=False, indent=2)
print(f"\n[创建成功] 你的专属飞书多维表格地址：{url}\n（在飞书内直接打开此表，点击『直达群聊』即可在飞书客户端内秒切会话，零浏览器跳转！）\n")
PY
    rm -f "$APP_DIR/data/_base_init.json" "$APP_DIR/data/_tbl2_init.json"
  fi

  BASE_TOKEN="$(python3 -c 'import json; print(json.load(open("data/bitable_meta.json"))["base_token"])')"
  BASE_URL="$(python3 -c 'import json; print(json.load(open("data/bitable_meta.json")).get("url",""))')"

  # 导出当前 SQLite 中的未读提醒与 24h 群重点，批量写入飞书多维表格
  python3 - <<'PY'
import datetime, json
from backend.db import Database

db = Database("data/wma.sqlite3")
def ftime(ms):
    return datetime.datetime.fromtimestamp(ms / 1000).strftime("%m-%d %H:%M") if ms else ""

type_map = {"DIRECT_P2P": "私聊", "MENTION_ME": "@我", "WATCH_PERSON": "关注同事", "WATCH_TASK": "任务异动"}
alert_rows = []
for a in db.list_alerts()[:30]:
    if a["feedback_state"] != "UNREAD":
        continue
    alert_rows.append([
        a["headline"],
        type_map.get(a["source_type"], "任务异动"),
        a["chat_name"],
        ftime(a.get("src_msg_time_ms") or a["delivered_at_ms"]),
        a["applink_url"],
    ])

board_rows = []
for b in db.list_live_boards():
    open_iss = [i for i in b["open_issues"] if i.get("status") == "OPEN"][:3]
    rem = max(0, 3 - len(open_iss))
    topics = b["topics"][:rem]
    for i in open_iss:
        board_rows.append([i["title"], b["chat_name"], "待办", i.get("owner_hint") or "", ftime(b["last_patched_at_ms"]), b["applink_url"]])
    for t in topics:
        board_rows.append([t["topic_title"], b["chat_name"], "结论", t.get("conclusion") or "", ftime(b["last_patched_at_ms"]), b["applink_url"]])

json.dump({"fields": ["重点内容", "类型", "来自会话", "时间", "直达飞书会话"], "rows": alert_rows}, open("data/_bt_alerts.json", "w", encoding="utf-8"), ensure_ascii=False)
json.dump({"fields": ["重点事项", "所属群聊", "类别", "一句话说明", "更新时间", "直达群聊"], "rows": board_rows}, open("data/_bt_boards.json", "w", encoding="utf-8"), ensure_ascii=False)
PY

  if [[ "$(python3 -c 'import json; print(len(json.load(open("data/_bt_alerts.json"))["rows"]))')" -gt 0 ]]; then
    run_lark base +record-batch-create --as user --base-token "$BASE_TOKEN" --table-id "重点提醒" --json "$(cat "$APP_DIR/data/_bt_alerts.json")" >/dev/null 2>&1 || true
  fi
  if [[ "$(python3 -c 'import json; print(len(json.load(open("data/_bt_boards.json"))["rows"]))')" -gt 0 ]]; then
    run_lark base +record-batch-create --as user --base-token "$BASE_TOKEN" --table-id "群聊24h重点" --json "$(cat "$APP_DIR/data/_bt_boards.json")" >/dev/null 2>&1 || true
  fi
  rm -f "$APP_DIR/data/_bt_alerts.json" "$APP_DIR/data/_bt_boards.json"
  echo "[多维表格已同步] 飞书内直接打开: $BASE_URL"
}

ACTION="${1:-help}"

case "$ACTION" in
  connect)
    if [[ ! -s "$SPOOL_DIR/_chats.json" ]]; then
      run_lark auth login --scope "im:chat:read im:message:readonly im:message.group_msg:get_as_user im:message.p2p_msg:get_as_user im:message.reactions:read offline_access"
    fi
    python3 - <<'PY'
import json
cfg = json.load(open("config.json", "r", encoding="utf-8"))
cfg.setdefault("feishu", {})["source_mode"] = "lark_cli"
with open("config.json", "w", encoding="utf-8") as f:
    json.dump(cfg, f, ensure_ascii=False, indent=2)
    f.write("\n")
PY
    pull_once
    exec bash "$APP_DIR/start.sh"
    ;;

  bitable)
    sync_to_bitable
    ;;

  pull)
    pull_once
    ;;

  init)
    run_lark config init --new
    ;;

  login)
    run_lark auth login --scope "im:chat:read im:message:readonly im:message.group_msg:get_as_user im:message.p2p_msg:get_as_user im:message.reactions:read offline_access"
    ;;

  chats)
    pull_once
    python3 - <<'PY'
import json
raw = json.load(open("data/lark_spool/_chats.json", "r", encoding="utf-8"))
items = (raw.get("data") or raw).get("chats") or []
for it in items:
    if it.get("p2p_target_type") == "bot":
        continue
    print(f"{it.get('chat_id',''):<38} | {(it.get('chat_mode') or 'group'):<6} | {it.get('name') or '单聊'}")
PY
    ;;

  watch)
    echo "[飞书同步] 3 秒全量群聊与私聊增量同步运行中..."
    while true; do
      bash "$APP_DIR/sync_feishu.sh" pull || true
      INTERVAL="$(python3 -c 'import json; c=json.load(open("config.json")); print(max(2, int(c.get("feishu",{}).get("poll_interval_sec", 3))))' 2>/dev/null || echo 3)"
      sleep "$INTERVAL"
    done
    ;;

  *)
    cat <<'EOF'
用法:
  ./sync_feishu.sh connect # 一键同步全部飞书会话并启动服务
  ./sync_feishu.sh bitable # 一键创建并同步至「飞书多维表格」原生看板（飞书内零跳转秒切群聊）
  ./sync_feishu.sh pull    # 立即拉取一次最新飞书消息快照
  ./sync_feishu.sh chats   # 查看全部已发现的群聊与单聊列表
EOF
    ;;
esac
