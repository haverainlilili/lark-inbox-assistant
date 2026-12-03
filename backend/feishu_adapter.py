"""
飞书无机器人用户态消息适配器与富文本解析模块
支持：
1. 自动从 _chats.json / _me.json / mentions 构建 open_id -> 真实同事姓名映射表，消除乱码尾号
2. 自动识别当前登录用户本人 open_id，精准标记「对方发来的私聊」与「群内 @我 / @所有人」
3. 自动剥离飞书富文本中的 <p> 等 HTML 标签，保持消息干净可读
"""

from __future__ import annotations

import datetime
import glob
import html
import json
import os
import re
import shutil
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

from .analyzer import is_trivial_or_noise


def find_lark_cli_bin() -> Optional[str]:
    for p in (shutil.which("lark-cli"),):
        if p and os.path.isfile(p):
            return p
    return None


def parse_timestamp_ms(val: Any) -> int:
    if val is None or val == "":
        return int(time.time() * 1000)
    if isinstance(val, (int, float)):
        n = int(val)
        return n * 1000 if n < 10_000_000_000 else n
    s = str(val).strip()
    if s.isdigit():
        n = int(s)
        return n * 1000 if n < 10_000_000_000 else n
    try:
        iso = s.replace("Z", "+00:00")
        dt = datetime.datetime.fromisoformat(iso)
        return int(dt.timestamp() * 1000)
    except Exception:
        return int(time.time() * 1000)


def clean_html_and_spaces(txt: str) -> str:
    if not txt:
        return ""
    txt = html.unescape(txt)
    txt = re.sub(r"<br\s*/?>", " ", txt, flags=re.IGNORECASE)
    txt = re.sub(r"</p>\s*<p[^>]*>", " ", txt, flags=re.IGNORECASE)
    txt = re.sub(r"<[^>]+>", "", txt)
    txt = re.sub(r"\s+", " ", txt)
    return txt.strip()


def parse_feishu_content(msg_type: str, raw_content: Any, mentions: Optional[List[Dict[str, Any]]] = None) -> str:
    mention_map = {}
    for m in mentions or []:
        if isinstance(m, dict) and m.get("key") and m.get("name"):
            mention_map[str(m["key"])] = f"@{m['name']}"

    def _finalize(txt: str) -> str:
        for k, v in mention_map.items():
            txt = txt.replace(k, v)
        txt = txt.replace("@_all", "@所有人")
        txt = re.sub(r"@_user_\d+", "@成员", txt)
        return clean_html_and_spaces(txt)

    if isinstance(raw_content, dict):
        obj = raw_content
    else:
        s = str(raw_content or "").strip()
        if not s:
            return ""
        if not s.startswith("{"):
            return _finalize(s)
        try:
            obj = json.loads(s)
        except Exception:
            return _finalize(s)

    if not isinstance(obj, dict):
        return _finalize(str(obj))

    if msg_type == "text" or "text" in obj:
        return _finalize(str(obj.get("text") or ""))
    if msg_type == "post" or "zh_cn" in obj or "en_us" in obj or "content" in obj:
        parts: List[str] = []
        payload = obj.get("zh_cn") or obj.get("en_us") or obj
        if isinstance(payload, dict):
            if payload.get("title"):
                parts.append(str(payload["title"]))
            for para in payload.get("content") or []:
                if isinstance(para, list):
                    line = "".join(
                        el.get("text", "")
                        or (f"@{el.get('user_name', '成员')}" if el.get("tag") == "at" else "")
                        for el in para
                        if isinstance(el, dict)
                    )
                    if line.strip():
                        parts.append(line.strip())
        if parts:
            return _finalize(" ".join(parts))
    if msg_type == "interactive":
        title = ((obj.get("header") or {}).get("title") or {}).get("content") or obj.get("title") or ""
        return _finalize(str(title) or "[卡片消息]")
    if msg_type == "file":
        return _finalize(f"[文件] {obj.get('file_name', '')}")
    if msg_type == "image":
        return "[图片]"
    return _finalize(str(obj.get("file_name") or obj.get("title") or f"[{msg_type}]"))


class FeishuAdapter:
    def __init__(self, get_config_fn) -> None:
        self._get_config = get_config_fn
        self._inbox_buffer: List[Dict[str, Any]] = []
        self._user_dir: Dict[str, str] = {}
        self.app_id = ""
        self._self_open_id: str = ""
        self._self_name: str = ""
        self.synced_through: Dict[str, int] = {}

    @property
    def spool_dir(self) -> str:
        base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        return os.path.join(base_dir, "data", "lark_spool")

    def refresh_identity_and_directory(self) -> Tuple[str, str, Dict[str, str]]:
        """从本地同步快照自动推断当前用户 open_id 与同事真实姓名通讯录。"""
        sdir = self.spool_dir
        user_map: Dict[str, str] = dict(self._user_dir)
        self_id = self._self_open_id
        self_name = self._self_name

        # 1. 读取 _me.json（若由 lark-cli whoami 导出）
        me_path = os.path.join(sdir, "_me.json")
        if os.path.isfile(me_path):
            try:
                me_raw = json.load(open(me_path, "r", encoding="utf-8"))
                me_data = me_raw.get("data") if isinstance(me_raw.get("data"), dict) else me_raw
                self.app_id = me_data.get("appId") or ""
                u_blk = ((me_data.get("identities") or {}).get("user") if isinstance(me_data, dict) else None) or me_data
                if isinstance(u_blk, dict):
                    oid = u_blk.get("openId") or u_blk.get("open_id") or u_blk.get("user_id") or ""
                    uname = u_blk.get("userName") or u_blk.get("name") or ""
                    if oid:
                        self_id = str(oid)
                    if uname:
                        self_name = str(uname)
                    if self_id and self_name:
                        user_map[self_id] = self_name
            except Exception:
                pass

        # 2. 从 _chats.json 的单聊目标提取同事姓名，并反推当前用户自己的 open_id
        chats_path = os.path.join(sdir, "_chats.json")
        if os.path.isfile(chats_path):
            try:
                raw = json.load(open(chats_path, "r", encoding="utf-8"))
                items = ((raw.get("data") or raw).get("chats")) or []
                owner_votes: Dict[str, int] = {}
                for c in items:
                    if c.get("chat_mode") == "p2p" and c.get("p2p_target_type") == "user":
                        tid = c.get("p2p_target_id") or ""
                        tname = (c.get("name") or "").strip()
                        oid = c.get("owner_id") or ""
                        if tid and tname:
                            user_map[tid] = tname
                        if oid and tid and oid != tid:
                            owner_votes[oid] = owner_votes.get(oid, 0) + 1
                if not self_id and owner_votes:
                    self_id = max(owner_votes.items(), key=lambda kv: kv[1])[0]
            except Exception:
                pass

        # 3. 从各群聊的 mentions 字段提取更多同事 open_id -> 姓名
        if os.path.isdir(sdir):
            for fp in glob.glob(os.path.join(sdir, "oc_*.json")):
                try:
                    d = json.load(open(fp, "r", encoding="utf-8"))
                    data_blk = d.get("data") if isinstance(d.get("data"), dict) else d
                    msgs = data_blk.get("messages") or data_blk.get("items") or []
                    for m in msgs:
                        if not isinstance(m, dict):
                            continue
                        s = m.get("sender") if isinstance(m.get("sender"), dict) else {}
                        if s.get("id") and s.get("name"):
                            user_map[str(s["id"])] = str(s["name"])
                        for mt in m.get("mentions") or []:
                            if isinstance(mt, dict) and mt.get("id") and mt.get("name"):
                                user_map[str(mt["id"])] = str(mt["name"])
                                if self_id and str(mt["id"]) == self_id and not self_name:
                                    self_name = str(mt["name"])
                except Exception:
                    continue

        self._user_dir = user_map
        self._self_open_id = self_id
        self._self_name = self_name
        return self_id, self_name, user_map

    def get_self_identity(self) -> Tuple[str, str]:
        if not self._self_open_id:
            self.refresh_identity_and_directory()
        return self._self_open_id, self._self_name

    def inspect_lark_cli_status(self) -> Dict[str, Any]:
        bin_path = find_lark_cli_bin()
        sdir = self.spool_dir
        chats_file = os.path.join(sdir, "_chats.json")
        msg_files = [
            p for p in glob.glob(os.path.join(sdir, "*.json"))
            if not os.path.basename(p).startswith("_")
        ] if os.path.isdir(sdir) else []
        self_id, self_name = self.get_self_identity()
        return {
            "installed": bool(bin_path),
            "bin_path": bin_path,
            "authenticated": os.path.isfile(chats_file),
            "synced_msg_files": len(msg_files),
            "self_open_id": self_id,
            "self_name": self_name,
        }

    def enqueue_simulated_message(
        self,
        chat_id: str,
        sender_open_id: str,
        sender_name: str,
        sender_role: str,
        text: str,
        thread_id: Optional[str] = None,
        parent_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        ts = int(time.time() * 1000)
        clean = clean_html_and_spaces(text)
        msg = {
            "message_id": f"om_sim_{uuid.uuid4().hex[:10]}",
            "chat_id": chat_id,
            "thread_id": thread_id,
            "root_id": parent_id,
            "parent_id": parent_id,
            "sender_open_id": sender_open_id,
            "sender_name": sender_name,
            "sender_role": sender_role,
            "clean_text": clean,
            "is_noise": 1 if is_trivial_or_noise(clean) else 0,
            "is_mention_me": "@所有人" in clean or "@我" in clean,
            "create_time_ms": ts,
        }
        self._inbox_buffer.append(msg)
        return msg

    def clear_simulated_messages(self) -> None:
        self._inbox_buffer.clear()

    def poll_incremental_messages(self, monitored_chats: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        drained: List[Dict[str, Any]] = []
        while self._inbox_buffer:
            drained.append(self._inbox_buffer.pop(0))

        cfg = self._get_config()
        if cfg.get("source_mode") == "lark_cli":
            self.refresh_identity_and_directory()
            drained.extend(self._poll_local_spool(monitored_chats))
        return drained

    def discover_synced_chats(self) -> List[Dict[str, Any]]:
        cfg = self._get_config()
        if cfg.get("source_mode") != "lark_cli":
            return []
        meta_path = os.path.join(self.spool_dir, "_chats.json")
        if not os.path.isfile(meta_path):
            return []
        try:
            with open(meta_path, "r", encoding="utf-8") as f:
                raw = json.load(f)
            data_blk = raw.get("data") if isinstance(raw.get("data"), dict) else raw
            items = data_blk.get("chats") or data_blk.get("items") or []
            allowed = set(cfg.get("sync_chat_ids") or [])
            out: List[Dict[str, Any]] = []
            for it in items:
                cid = it.get("chat_id") or ""
                if not cid:
                    continue
                if allowed and cid not in allowed:
                    continue
                if not allowed and it.get("p2p_target_type") == "bot":
                    continue
                cmode = it.get("chat_mode") or it.get("chat_type") or "group"
                if cmode not in ("p2p", "group", "topic"):
                    cmode = "p2p" if "p2p" in str(cmode).lower() else "group"
                cname = (it.get("name") or it.get("chat_name") or "").strip()
                if not cname:
                    cname = f"单聊 {cid[-6:]}" if cmode == "p2p" else f"群聊 {cid[-6:]}"
                out.append(
                    {
                        "chat_id": cid,
                        "chat_mode": cmode,
                        "chat_name": cname,
                        "avatar_tag": cname[0] if cname else ("私" if cmode == "p2p" else "群"),
                        "member_count": int(it.get("user_count") or it.get("member_count") or (2 if cmode == "p2p" else 10)),
                    }
                )
            return out
        except Exception:
            return []

    def _poll_local_spool(self, monitored_chats: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        sdir = self.spool_dir
        if not os.path.isdir(sdir):
            return []
        mon_map = {c["chat_id"]: c for c in monitored_chats}
        collected: List[Dict[str, Any]] = []
        for fpath in sorted(glob.glob(os.path.join(sdir, "*.json"))):
            if os.path.basename(fpath).startswith("_"):
                continue
            try:
                with open(fpath, "r", encoding="utf-8") as f:
                    stamp = os.fstat(f.fileno()).st_mtime_ns // 1_000_000
                    payload = json.load(f)
                cid = payload.get("chat_id") or os.path.splitext(os.path.basename(fpath))[0]
                if cid not in mon_map:
                    continue
                chat_obj = mon_map[cid]
                wm_ms = chat_obj.get("last_msg_create_time_ms", 0)
                data_blk = payload.get("data") if isinstance(payload.get("data"), dict) else payload
                items = data_blk.get("messages") or data_blk.get("items") or []
                for it in items:
                    collected.extend(self._normalize_item(cid, chat_obj, it, wm_ms))
                if payload.get("ok") is not False:
                    self.synced_through[cid] = stamp
            except Exception:
                continue
        collected.sort(key=lambda x: x["create_time_ms"])
        return collected

    def _normalize_item(
        self,
        chat_id: str,
        chat_obj: Dict[str, Any],
        it: Dict[str, Any],
        watermark_ms: int,
    ) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        if not isinstance(it, dict) or it.get("deleted") is True:
            return out
        msg_type = str(it.get("msg_type") or "text")
        if msg_type == "system":
            return out

        ctime = parse_timestamp_ms(it.get("create_time") or it.get("create_time_ms"))
        body = it.get("body") if isinstance(it.get("body"), dict) else {}
        raw_content = it.get("content") if it.get("content") is not None else body.get("content", "")
        mentions = it.get("mentions") if isinstance(it.get("mentions"), list) else []
        text = parse_feishu_content(msg_type, raw_content, mentions=mentions)
        if msg_type == "file" and text and not text.startswith("[文件]"):
            text = "[文件] " + text

        sender = it.get("sender") if isinstance(it.get("sender"), dict) else {}
        sender_id = str(
            sender.get("id")
            or sender.get("sender_id")
            or it.get("sender_id")
            or "ou_unknown"
        )
        # 优先使用消息自带姓名 -> 通讯录反查姓名 -> 单聊会话对方姓名 -> 本人标记
        sender_name = str(sender.get("name") or it.get("sender_name") or "").strip()
        if not sender_name and sender_id in self._user_dir:
            sender_name = self._user_dir[sender_id]
        if not sender_name and chat_obj.get("chat_mode") == "p2p":
            if self._self_open_id and sender_id == self._self_open_id:
                sender_name = self._self_name or "我"
            else:
                sender_name = chat_obj.get("chat_name") or "对方"
        if not sender_name:
            if self._self_open_id and sender_id == self._self_open_id:
                sender_name = self._self_name or "我"
            else:
                sender_name = "群成员"

        # 精确判定是否 @了自己 或 @所有人
        raw_str = str(raw_content or "")
        mentioned_ids = {str(m.get("id")) for m in mentions if isinstance(m, dict) and m.get("id")}
        mentioned_keys = {str(m.get("key")) for m in mentions if isinstance(m, dict) and m.get("key")}
        is_mention_me = False
        if self._self_open_id and self._self_open_id in mentioned_ids:
            is_mention_me = True
        elif "@_all" in raw_str or "@_all" in mentioned_keys or "@所有人" in text:
            is_mention_me = True
        elif self._self_name and f"@{self._self_name}" in text:
            is_mention_me = True

        if ctime > watermark_ms and text:
            out.append(
                {
                    "message_id": it.get("message_id", f"om_{uuid.uuid4().hex[:10]}"),
                    "chat_id": chat_id,
                    "thread_id": it.get("thread_id"),
                    "root_id": it.get("root_id"),
                    "parent_id": it.get("parent_id"),
                    "sender_open_id": sender_id,
                    "sender_name": sender_name,
                    "sender_role": "",
                    "clean_text": text,
                    "is_noise": 1 if is_trivial_or_noise(text) else 0,
                    "is_mention_me": is_mention_me,
                    "create_time_ms": ctime,
                }
            )
        for reply in it.get("thread_replies") or []:
            out.extend(self._normalize_item(chat_id, chat_obj, reply, watermark_ms))
        return out
