"""
工作消息助手 - 纯异步零外部依赖 HTTP + SSE 服务端
基于 Python 标准库 asyncio 实现高并发 REST 接口、SSE 实时事件流推送与静态驾驶舱托管
"""

from __future__ import annotations

import asyncio
import json
import mimetypes
import os
import signal
import re
import sqlite3
import sys
import urllib.parse
from http import HTTPStatus
from typing import Any, Dict, Optional, Tuple

from .db import Database, now_ms
from .pipeline import DualTrackPipeline
from .followup import draft, mention_options
from .semantic_followup import make_plan


class AsyncCockpitServer:
    def __init__(self, db_path: str, frontend_dir: str, host: str = "127.0.0.1", port: int = 8765) -> None:
        self.db = Database(db_path)
        self.db.ensure_seed_data()
        self.pipeline = DualTrackPipeline(self.db)
        self.frontend_dir = os.path.abspath(frontend_dir)
        self.host = host
        self.port = port
        self._server: Optional[asyncio.AbstractServer] = None
        self._stopping = False
        self._active_writers: set[asyncio.StreamWriter] = set()

    async def start(self) -> None:
        self._stopping = False
        await self.pipeline.start()
        self._server = await asyncio.start_server(self._handle_client, self.host, self.port)

    async def stop(self) -> None:
        self._stopping = True
        await self.pipeline.stop()
        # 主动唤醒并关闭所有浏览器 SSE 长连接，防止 wait_closed 永久挂起导致 Ctrl+C 失效
        for q in list(self.pipeline._sse_queues):
            try:
                q.put_nowait(None)
            except Exception:
                pass
        for w in list(self._active_writers):
            try:
                w.close()
            except Exception:
                pass
        self._active_writers.clear()
        if self._server:
            self._server.close()
            try:
                await asyncio.wait_for(self._server.wait_closed(), timeout=1.5)
            except Exception:
                pass

    async def _handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._active_writers.add(writer)
        try:
            req_line = await asyncio.wait_for(reader.readline(), timeout=15)
            if not req_line:
                writer.close()
                return
            parts = req_line.decode("utf-8", errors="replace").strip().split(" ")
            if len(parts) < 2:
                writer.close()
                return
            method, raw_target = parts[0].upper(), parts[1]

            headers: Dict[str, str] = {}
            while True:
                hline = await asyncio.wait_for(reader.readline(), timeout=10)
                if not hline or hline in (b"\r\n", b"\n"):
                    break
                decoded = hline.decode("utf-8", errors="replace").strip()
                if ":" in decoded:
                    k, v = decoded.split(":", 1)
                    headers[k.strip().lower()] = v.strip()

            content_len = int(headers.get("content-length", "0") or "0")
            body_bytes = await asyncio.wait_for(reader.readexactly(content_len), timeout=15) if content_len > 0 else b""

            parsed_url = urllib.parse.urlparse(raw_target)
            path = parsed_url.path
            query = urllib.parse.parse_qs(parsed_url.query)

            if path.startswith("/api/") and method not in ("GET", "OPTIONS"):
                host = headers.get("host", "")
                origin = headers.get("origin")
                local_host = host.split(":")[0] in ("127.0.0.1", "localhost")
                if not local_host or (origin and origin != "http://" + host):
                    await self._send_json(writer, 403, {"ok": False, "error": "请从本机助手操作"})
                    return

            if method == "OPTIONS":
                await self._send_json(writer, 200, {"ok": True})
                return

            if method == "GET" and path == "/api/events/stream":
                await self._handle_sse(writer)
                return

            if path.startswith("/api/"):
                status, payload = await self._route_api(method, path, query, body_bytes)
                await self._send_json(writer, status, payload)
            else:
                await self._serve_static(writer, path)
        except Exception as exc:
            try:
                await self._send_json(writer, 500, {"ok": False, "error": str(exc)})
            except Exception:
                pass
        finally:
            self._active_writers.discard(writer)
            try:
                if not writer.is_closing():
                    writer.close()
            except Exception:
                pass

    async def _handle_sse(self, writer: asyncio.StreamWriter) -> None:
        head = (
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: text/event-stream; charset=utf-8\r\n"
            "Cache-Control: no-cache\r\n"
            "Connection: keep-alive\r\n"
            "Access-Control-Allow-Origin: *\r\n\r\n"
        )
        writer.write(head.encode("utf-8"))
        await writer.drain()

        q = self.pipeline.subscribe_sse()
        try:
            hello = {
                "type": "connected",
                "ts": now_ms(),
                "data": {
                    "last_poll_at_ms": self.pipeline.last_poll_at_ms,
                    "metrics": self.db.get_dashboard_metrics(),
                },
            }
            writer.write(f"data: {json.dumps(hello, ensure_ascii=False)}\n\n".encode("utf-8"))
            await writer.drain()

            while not self._stopping:
                try:
                    ev = await asyncio.wait_for(q.get(), timeout=12.0)
                    if ev is None or self._stopping:
                        break
                    writer.write(f"data: {json.dumps(ev, ensure_ascii=False)}\n\n".encode("utf-8"))
                    await writer.drain()
                except asyncio.TimeoutError:
                    if self._stopping:
                        break
                    hb = {
                        "type": "heartbeat",
                        "ts": now_ms(),
                        "data": {
                            "last_poll_at_ms": self.pipeline.last_poll_at_ms,
                            "poll_cycles": self.pipeline.poll_cycles,
                        },
                    }
                    writer.write(f"data: {json.dumps(hb, ensure_ascii=False)}\n\n".encode("utf-8"))
                    await writer.drain()
        except Exception:
            pass
        finally:
            self.pipeline.unsubscribe_sse(q)

    async def _route_api(
        self,
        method: str,
        path: str,
        query: Dict[str, List[str]],
        body_bytes: bytes,
    ) -> Tuple[int, Dict[str, Any]]:
        body = json.loads(body_bytes.decode("utf-8")) if body_bytes else {}

        flow = self.pipeline.followups
        if method == "POST" and path.startswith("/api/followups/"):
            try:
                task_id = body.get("task_id")
                if path in ("/api/followups/mentions", "/api/followups/draft"):
                    groups = [{"id":c["chat_id"],"name":c["chat_name"]} for c in self.db.list_chats()
                              if c["chat_mode"] in ("group","topic")]
                    choices = mention_options(flow.recipients() + groups)
                    if path.endswith("/mentions"):
                        return 200, {"ok":True, "items":choices}
                if path == "/api/followups/draft":
                    task = self.db._query_one("SELECT title FROM watch_tasks WHERE task_id=?",(task_id,))
                    if not task:
                        raise ValueError("关注任务不存在")
                    people = [p for p in choices if p["id"].startswith("ou_")]
                    description = body.get("description", "").strip()
                    default_speaker = body.get("default_speaker") or ""
                    if default_speaker and not any(p["id"] == default_speaker for p in people):
                        raise ValueError("请重新选择要监听的发言人")
                    cfg = self.db.get_config()
                    if flow.demo_model or cfg.get("source_mode")=="lark_cli" or cfg.get("llm_enabled"):
                        steps, source = await asyncio.to_thread(make_plan,flow.analyzer,description,task["title"],choices,default_speaker)
                        return 200, {"ok":True,"semantic":True,"steps":steps,"people":people,"source":source}
                    # Peel an explicitly selected source group off the beginning of the instruction.
                    source = ""
                    for group in sorted((p for p in choices if p["id"].startswith("oc_")),key=lambda p:-len(p["token"])):
                        prefix = re.match(r"^(?:在\s*)?" + re.escape(group["token"]) + r"\s*(?:群里|群中|里|中)?[，,:：\s]*",description)
                        if not prefix:
                            inline = re.search(r"在\s*" + re.escape(group["token"]) + r"\s*(?:群里|群中|里|中)?\s*(?=说|表示|回复)",description)
                            if inline:
                                source = group["id"]
                                description = description[:inline.start()] + description[inline.end():]
                                break
                        if prefix:
                            source = group["id"]
                            description = description[prefix.end():]
                            break
                    steps = draft(description,task["title"],people)
                    for step in steps:
                        if not step.get("speaker_name"):
                            step["speaker"] = default_speaker
                    return 200, {"ok": True, "steps": steps, "people": people, "source":source}
                if path == "/api/followups/enable":
                    cfg = self.db.get_config()
                    semantic = bool(flow.demo_model or cfg.get("source_mode")=="lark_cli" or cfg.get("llm_enabled"))
                    flow.save(task_id, body, semantic=semantic)
                elif path in ("/api/followups/send","/api/followups/retry"):
                    retry = path.endswith("/retry")
                    action_id = body.get("id")
                    await flow.send(action_id,None if retry else body.get("note"),retry=retry)
                    outcome = self.db._query_one("SELECT status,error FROM followups WHERE id=?",(action_id,))
                    await self.pipeline.broadcast("tasks_updated", {})
                    accepted = outcome["status"] in ("simulated","sent","workflow_submitted")
                    return (200 if accepted else 409), {"ok":accepted, **outcome}
                elif path == "/api/followups/mode":
                    mode = body.get("mode")
                    if mode not in ("auto","review") or not self.db._exec(
                        "UPDATE followups SET mode=? WHERE id=? AND status='waiting'",(mode,body.get("id"))
                    ):
                        raise ValueError("只有等待触发的步骤可以切换模式")
                elif path == "/api/followups/cancel":
                    if not self.db._exec("UPDATE followups SET status='cancelled' WHERE id=? AND status IN ('waiting','review','check','unavailable')",(body.get("id"),)):
                        raise ValueError("该步骤已结束或正在发送")
                else:
                    return 404, {"ok":False,"error":"未知操作"}
                await self.pipeline.broadcast("tasks_updated", {})
                return 200, {"ok": True}
            except sqlite3.IntegrityError:
                return 409, {"ok":False,"error":"该任务已有同类步骤，请先取消再重新安排"}
            except (ValueError, TypeError) as exc:
                return 400, {"ok":False,"error":str(exc)}

        if method == "GET" and path == "/api/bootstrap":
            cfg = self.db.get_config()
            # Mask secret key in UI response
            safe_cfg = dict(cfg)
            if safe_cfg.get("llm_api_key"):
                safe_cfg["llm_api_key_masked"] = safe_cfg["llm_api_key"][:6] + "..."
            safe_cfg.pop("llm_api_key", None)
            if safe_cfg.get("feishu_user_token"):
                safe_cfg["feishu_user_token_masked"] = safe_cfg["feishu_user_token"][:8] + "..."
            safe_cfg.pop("feishu_user_token", None)

            loop = asyncio.get_running_loop()
            cli_status = await loop.run_in_executor(None, self.pipeline.adapter.inspect_lark_cli_status)
            alerts = self.db.list_alerts()
            chats = self.db.list_chats()
            return 200, {
                "ok": True,
                "config": safe_cfg,
                "lark_cli_status": cli_status,
                "version": "V2",
                "followups": flow.list(),
                "metrics": self.db.get_dashboard_metrics(),
                "alerts": alerts,
                "inbox_cards": self.db.build_inbox_cards(alerts, chats),
                "boards": self.db.list_live_boards(),
                "tasks": self.db.list_watch_tasks(),
                "persons": self.db.list_watch_persons(),
                "chats": chats,
                "last_poll_at_ms": self.pipeline.last_poll_at_ms,
            }

        if method == "GET" and path == "/api/context":
            chat_id = (query.get("chat_id") or [""])[0]
            ev_raw = (query.get("evidence_ids") or [""])[0]
            ev_ids = [x for x in ev_raw.split(",") if x]
            ctx = self.db.get_message_context(chat_id, ev_ids, window=8)
            return 200, {"ok": True, **ctx}

        if method == "POST" and path == "/api/alerts/feedback":
            alert_id = body.get("alert_id", "")
            action = body.get("action", "KNOWN")
            snooze_min = int(body.get("snooze_minutes", 120))
            if "alert_versions" in body:
                versions = body["alert_versions"]
                if not isinstance(versions, list) or not versions or len(versions) > 100 or any(
                    not isinstance(v, dict) or not isinstance(v.get("alert_id"), str)
                    or type(v.get("merged_count")) is not int or v["merged_count"] < 1 for v in versions
                ):
                    return 400, {"ok": False, "error": "无效的私聊提醒"}
                updates = [
                    result for aid, count in {v["alert_id"]: v["merged_count"] for v in versions}.items()
                    if (result := self.db.apply_alert_feedback(aid, action, snooze_min, expected_merged_count=count))
                ]
                await self.pipeline.broadcast("alert_feedback", {"alerts": updates})
                return 200, {"ok": True, "updated": len(updates)}
            updated = self.db.apply_alert_feedback(alert_id, action, snooze_minutes=snooze_min)
            if not updated:
                return 404, {"ok": False, "error": "提醒不存在"}
            metrics = self.db.get_dashboard_metrics()
            await self.pipeline.broadcast("alert_feedback", {"alert": updated, "metrics": metrics})
            return 200, {"ok": True, "alert": updated, "metrics": metrics}

        if method == "POST" and path == "/api/boards/refresh":
            cid = body.get("chat_id") or None
            res = await self.pipeline.run_dirty_digest_sweep(chat_id=cid, force=True)
            return 200, {"ok": True, **res}

        if method == "POST" and path == "/api/boards/read-state":
            bulk = "boards" in body
            marks = body.get("boards", [body])
            if not isinstance(marks, list) or not marks:
                return 400, {"ok": False, "error": "无效的群聊阅读状态"}
            current = {b["chat_id"]: b["read_cursor_ms"] for b in self.db.list_live_boards()}
            cursors = {}
            for mark in marks:
                if not isinstance(mark, dict):
                    return 400, {"ok": False, "error": "无效的群聊阅读状态"}
                cid, through_ms = mark.get("chat_id"), mark.get("through_ms")
                if not isinstance(cid, str) or not cid or type(through_ms) is not int or through_ms < int(bulk):
                    return 400, {"ok": False, "error": "无效的群聊阅读状态"}
                if cid not in current:
                    if bulk:
                        continue
                    return 404, {"ok": False, "error": "群聊汇总不存在"}
                if through_ms > current[cid]:
                    if bulk:
                        continue
                    return 409, {"ok": False, "error": "汇总已变化，请刷新后重试"}
                cursors[cid] = max(cursors.get(cid, 0), through_ms)
            if cursors:
                self.db.set_board_read_through(cursors)
                await self.pipeline.broadcast("board_read_changed", {"chat_ids": list(cursors)})
            return 200, {"ok": True, "updated": len(cursors)}

        if method == "POST" and path == "/api/tasks":
            title = (body.get("title") or "").strip()
            if not title:
                return 400, {"ok": False, "error": "任务标题不能为空"}
            chat_ids = body.get("chat_ids") or []
            if not chat_ids:
                return 400, {"ok": False, "error": "请至少绑定一个关联会话"}
            kws = [x.strip() for x in (body.get("keywords") or []) if x.strip()]
            task = self.db.create_watch_task(
                title=title,
                keywords=kws,
                key_person_ids=body.get("key_person_ids") or [],
                priority=int(body.get("priority", 1)),
                watch_conditions=body.get("watch_conditions")
                or ["STAGE_COMPLETED", "BLOCKER_NEW", "BLOCKER_RESOLVED", "ETA_CHANGED", "DECISION_REQUIRED"],
                chat_ids=chat_ids,
            )
            # Optional dual-track link from an open issue on Live Group Board
            if body.get("from_board_chat_id") and body.get("from_issue_id"):
                self.db.link_issue_to_task(body["from_board_chat_id"], body["from_issue_id"], task["task_id"])
            await self.pipeline.broadcast(
                "tasks_updated",
                {"tasks": self.db.list_watch_tasks(), "boards": self.db.list_live_boards()},
            )
            return 200, {"ok": True, "task": task, "tasks": self.db.list_watch_tasks(), "boards": self.db.list_live_boards()}

        if method == "DELETE" and path.startswith("/api/tasks/"):
            tid = path.rsplit("/", 1)[-1]
            self.db.delete_watch_task(tid)
            return 200, {"ok": True, "tasks": self.db.list_watch_tasks()}

        if method == "POST" and path == "/api/persons":
            name = (body.get("target_name") or "").strip()
            open_id = (body.get("target_open_id") or "").strip() or f"ou_{name}"
            if not name:
                return 400, {"ok": False, "error": "关注人姓名不能为空"}
            person = self.db.upsert_watch_person(
                target_open_id=open_id,
                target_name=name,
                target_role=body.get("target_role", ""),
                filter_mode=body.get("filter_mode", "NON_TRIVIAL"),
                scoped_chat_ids=body.get("scoped_chat_ids") or [],
            )
            return 200, {"ok": True, "person": person, "persons": self.db.list_watch_persons()}

        if method == "DELETE" and path.startswith("/api/persons/"):
            pid = path.rsplit("/", 1)[-1]
            self.db.delete_watch_person(pid)
            return 200, {"ok": True, "persons": self.db.list_watch_persons()}

        if method == "PATCH" and path.startswith("/api/chats/"):
            cid = path.rsplit("/", 1)[-1]
            updated = self.db.update_chat_settings(cid, body)
            return 200, {"ok": True, "chat": updated, "chats": self.db.list_chats(), "boards": self.db.list_live_boards()}

        if method == "POST" and path == "/api/chats":
            cid = (body.get("chat_id") or "").strip()
            cname = (body.get("chat_name") or "").strip()
            cmode = body.get("chat_mode", "group")
            if not cid or not cname:
                return 400, {"ok": False, "error": "chat_id 与会话名称不能为空"}
            self.db.upsert_monitored_chat(cid, cmode, cname, avatar_tag="私" if cmode == "p2p" else "群")
            return 200, {"ok": True, "chats": self.db.list_chats(), "boards": self.db.list_live_boards()}

        if method == "POST" and path == "/api/settings":
            patch = {}
            for k in (
                "source_mode",
                "llm_enabled",
                "llm_base_url",
                "llm_model",
                "ntfy_topic_url",
                "poll_interval_sec",
                "task_window_sec",
                "digest_interval_sec",
            ):
                if k in body:
                    patch[k] = body[k]
            if body.get("llm_api_key"):
                patch["llm_api_key"] = body["llm_api_key"].strip()
            if body.get("feishu_user_token"):
                patch["feishu_user_token"] = body["feishu_user_token"].strip()
            self.db.update_config(patch)
            return 200, {"ok": True}

        if path.startswith("/api/simulate/") and self.db.get_config()["source_mode"] != "simulator":
            return 403, {"ok": False, "error": "演示操作仅在模拟实例中可用"}

        if method == "POST" and path == "/api/simulate/message":
            chat_id = body.get("chat_id", "oc_pay_v24")
            sender_open_id = body.get("sender_open_id", "ou_chen_dev")
            sender_name = body.get("sender_name", "陈工")
            sender_role = body.get("sender_role", "研发")
            text = (body.get("text") or "").strip()
            if not text:
                return 400, {"ok": False, "error": "测试消息内容不能为空"}
            msg = self.pipeline.adapter.enqueue_simulated_message(
                chat_id=chat_id,
                sender_open_id=sender_open_id,
                sender_name=sender_name,
                sender_role=sender_role,
                text=text,
                thread_id=body.get("thread_id"),
                parent_id=body.get("parent_id"),
            )
            await self.pipeline.run_poll_cycle_once()
            if body.get("flush_task_window_immediately"):
                await self.pipeline.flush_task_window_now(chat_id)
            return 200, {"ok": True, "message": msg}

        if method == "POST" and path == "/api/simulate/scenario":
            res = await self.pipeline.play_live_demo_scenario()
            return 200, {"ok": True, **res}

        if method == "POST" and path == "/api/simulate/reset":
            if not self.pipeline.reset_simulator():
                return 409, {"ok": False, "error": "演示正在播放，请结束后再重置"}
            await self.pipeline.broadcast(
                "workspace_reset",
                {
                    "metrics": self.db.get_dashboard_metrics(),
                    "alerts": self.db.list_alerts(),
                    "boards": self.db.list_live_boards(),
                    "tasks": self.db.list_watch_tasks(),
                },
            )
            return 200, {"ok": True}

        return 404, {"ok": False, "error": f"Unknown endpoint: {method} {path}"}

    async def _serve_static(self, writer: asyncio.StreamWriter, path: str) -> None:
        rel = "index.html" if path in ("/", "") else path.lstrip("/")
        safe_path = os.path.normpath(os.path.join(self.frontend_dir, rel))
        if not safe_path.startswith(self.frontend_dir) or not os.path.isfile(safe_path):
            safe_path = os.path.join(self.frontend_dir, "index.html")
        if not os.path.isfile(safe_path):
            await self._send_json(writer, 404, {"ok": False, "error": "Frontend asset not found"})
            return

        ctype, _ = mimetypes.guess_type(safe_path)
        ctype = ctype or "application/octet-stream"
        if ctype.startswith("text/") or ctype in ("application/javascript", "application/json"):
            ctype += "; charset=utf-8"

        with open(safe_path, "rb") as f:
            data = f.read()
        head = (
            f"HTTP/1.1 200 OK\r\n"
            f"Content-Type: {ctype}\r\n"
            f"Content-Length: {len(data)}\r\n"
            f"Cache-Control: no-cache\r\n"
            f"Connection: close\r\n\r\n"
        )
        writer.write(head.encode("utf-8") + data)
        await writer.drain()

    async def _send_json(self, writer: asyncio.StreamWriter, status: int, payload: Dict[str, Any]) -> None:
        phrase = HTTPStatus(status).phrase
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        head = (
            f"HTTP/1.1 {status} {phrase}\r\n"
            f"Content-Type: application/json; charset=utf-8\r\n"
            f"Content-Length: {len(data)}\r\n"
            f"Access-Control-Allow-Origin: *\r\n"
            f"Access-Control-Allow-Methods: GET, POST, PATCH, DELETE, OPTIONS\r\n"
            f"Access-Control-Allow-Headers: Content-Type, Authorization\r\n"
            f"Connection: close\r\n\r\n"
        )
        writer.write(head.encode("utf-8") + data)
        await writer.drain()


async def main_async() -> None:
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    db_path = os.environ.get("WMA_DB_PATH", os.path.join(base_dir, "data", "wma.sqlite3"))
    frontend_dir = os.path.join(base_dir, "frontend")
    host = os.environ.get("WMA_HOST", "127.0.0.1")
    port = int(os.environ.get("WMA_PORT", "8765"))

    srv = AsyncCockpitServer(db_path=db_path, frontend_dir=frontend_dir, host=host, port=port)
    await srv.start()
    print(f"[工作消息助手] 专属驾驶舱已启动: http://{host}:{port}", flush=True)

    stop_ev = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_ev.set)
        except NotImplementedError:
            pass
    await stop_ev.wait()
    await srv.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main_async())
    except KeyboardInterrupt:
        sys.exit(0)
