"""
工作消息助手 - 核心双轨异步流水线引擎
包含：
1. 3 秒统一活跃差分采集总线（Ingestion Bus）
2. 秒级事件监控轨：
   - 指定用户：0 秒防抖直通 + 15 秒同人连发原地合并更新（免连响）
   - 指定任务：8 秒滑动合并窗（补齐断句）+ 多对多跨群路由 + 增量状态差分 + 原文证据校验
3. 3 分钟群聊活态态势轨：
   - 脏标记门禁（dirty_msg_count >= 1 才调模型，零新消息零开销）
   - 20 秒活跃打字尾端顺延（最长不超 5 分钟）
   - JSON Patch 局部增量维护 + [刚刚更新] 微标
4. 跨群实战演练剧本播放器（6 波真实办公并发消息流一键体验）
"""

from __future__ import annotations

import asyncio
import json
import time
import urllib.request
from typing import Any, Callable, Dict, List, Optional

from .analyzer import AIAnalyzer, is_trivial_or_noise
from .db import Database, now_ms
from .feishu_adapter import FeishuAdapter
from .followup import Followups


class DualTrackPipeline:
    def __init__(self, db: Database) -> None:
        self.db = db
        self.analyzer = AIAnalyzer(self.db.get_config)
        self.adapter = FeishuAdapter(self.db.get_config)
        self.followups = Followups(db, self.adapter)
        self._semantic_job = None

        # SSE subscribers: list of asyncio.Queue
        self._sse_queues: List[asyncio.Queue] = []

        # Anti-burst merge tracker for watched persons: key -> (alert_id, expires_at_ms)
        self._person_burst_cache: Dict[str, tuple[str, int]] = {}

        # 8-second sliding merge window per chat for watched tasks: chat_id -> list of messages
        self._task_buffers: Dict[str, List[Dict[str, Any]]] = {}
        self._task_timers: Dict[str, asyncio.Task] = {}

        # Runtime state
        self._running = False
        self._bg_tasks: List[asyncio.Task] = []
        self._scenario_running = False
        self.last_poll_at_ms: int = now_ms()
        self.poll_cycles: int = 0

    # -------------------- SSE Pub/Sub & ntfy Push --------------------
    def subscribe_sse(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=100)
        self._sse_queues.append(q)
        return q

    def unsubscribe_sse(self, q: asyncio.Queue) -> None:
        if q in self._sse_queues:
            self._sse_queues.remove(q)

    async def broadcast(self, event_type: str, payload: Dict[str, Any]) -> None:
        dead = []
        msg = {"type": event_type, "ts": now_ms(), "data": payload}
        for q in list(self._sse_queues):
            try:
                q.put_nowait(msg)
            except asyncio.QueueFull:
                dead.append(q)
        for q in dead:
            self.unsubscribe_sse(q)

    def _push_ntfy_async(self, alert: Dict[str, Any], is_merge: bool = False) -> None:
        cfg = self.db.get_config()
        ntfy_url = (cfg.get("ntfy_topic_url") or "").strip()
        if not ntfy_url:
            return

        def _send() -> None:
            try:
                prio_map = {0: "5", 1: "4", 2: "3"}
                req = urllib.request.Request(
                    ntfy_url,
                    data=alert["headline"].encode("utf-8"),
                    headers={
                        "Title": f"{'[追更] ' if is_merge else ''}工作消息助手 · {alert['chat_name']}",
                        "Priority": prio_map.get(alert.get("priority", 1), "4"),
                        "Click": alert.get("applink_url", ""),
                    },
                    method="POST",
                )
                urllib.request.urlopen(req, timeout=4).close()
            except Exception:
                pass

        asyncio.get_running_loop().run_in_executor(None, _send)

    # -------------------- Lifecycle --------------------
    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._bg_tasks = [
            asyncio.create_task(self._poll_bus_loop()),
            asyncio.create_task(self._digest_board_loop()),
        ]

    async def stop(self) -> None:
        self._running = False
        if self._semantic_job:
            self._semantic_job.cancel()
        for t in self._bg_tasks + list(self._task_timers.values()):
            t.cancel()
        self._bg_tasks.clear()
        self._task_timers.clear()

    # -------------------- 1. Unified 3s Ingestion Bus --------------------
    async def _poll_bus_loop(self) -> None:
        while self._running:
            try:
                await self.run_poll_cycle_once()
            except Exception:
                pass
            cfg = self.db.get_config()
            interval = max(1.0, float(cfg.get("poll_interval_sec", 3)))
            await asyncio.sleep(interval)

    async def run_poll_cycle_once(self) -> int:
        cfg = self.db.get_config()
        if cfg.get("source_mode") == "lark_cli":
            purged = self.db.purge_demo_seed_data()
            if purged > 0:
                await self.broadcast(
                    "workspace_reset",
                    {
                        "metrics": self.db.get_dashboard_metrics(),
                        "alerts": self.db.list_alerts(),
                        "boards": self.db.list_live_boards(),
                        "tasks": self.db.list_watch_tasks(),
                    },
                )

        loop = asyncio.get_running_loop()
        discovered = await loop.run_in_executor(None, self.adapter.discover_synced_chats)
        for dc in discovered:
            self.db.upsert_monitored_chat(
                chat_id=dc["chat_id"],
                chat_mode=dc["chat_mode"],
                chat_name=dc["chat_name"],
                avatar_tag=dc.get("avatar_tag") or ("私" if dc["chat_mode"] == "p2p" else "群"),
                member_count=dc.get("member_count", 2),
            )

        chats = self.db.list_chats()
        empty_chat_ids = {c["chat_id"] for c in chats if c.get("last_msg_create_time_ms", 0) == 0}
        group_chat_ids = {c["chat_id"] for c in chats if c.get("enable_digest_track")}

        new_msgs = await loop.run_in_executor(None, self.adapter.poll_incremental_messages, chats)
        self.last_poll_at_ms = now_ms()
        self.poll_cycles += 1

        processed = 0
        initial_backfill_groups: set[str] = set()
        now_ts = now_ms()
        fresh_alert_cutoff = now_ts - 5 * 60 * 1000
        cutoff_24h = now_ts - 24 * 3600 * 1000
        self_open_id, self_name = self.adapter.get_self_identity()
        if self_open_id:
            self.db._exec(
                """
                INSERT INTO system_config(key, value_json, updated_at)
                VALUES ('self_open_id', ?, ?)
                ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json, updated_at = excluded.updated_at
                """,
                (json.dumps(self_open_id, ensure_ascii=False), now_ts),
            )

        for m in new_msgs:
            cid = m["chat_id"]
            inserted = self.db.insert_message_raw(
                message_id=m["message_id"],
                chat_id=cid,
                thread_id=m.get("thread_id"),
                root_id=m.get("root_id"),
                parent_id=m.get("parent_id"),
                sender_open_id=m["sender_open_id"],
                sender_name=m["sender_name"],
                sender_role=m.get("sender_role", ""),
                clean_text=m["clean_text"],
                is_noise=m.get("is_noise", 0),
                create_time_ms=m["create_time_ms"],
                mark_dirty=True,
                is_mention_me=int(bool(m.get("is_mention_me", False))),
            )
            if not inserted:
                continue
            processed += 1
            if cid in empty_chat_ids and cid in group_chat_ids and not m.get("is_noise"):
                initial_backfill_groups.add(cid)

            await self.broadcast("message_ingested", {"message": m, "metrics": self.db.get_dashboard_metrics()})

            # 首次拉取历史消息时：近 24h 内的「对方私聊」与「群内 @自己」正常进入重点提醒，其余超过 5 分钟的普通历史不刷屏
            if cid in empty_chat_ids and m["create_time_ms"] < fresh_alert_cutoff:
                chat_info = self.db.get_chat(cid)
                is_recent_24h = m["create_time_ms"] >= cutoff_24h
                is_other = not self_open_id or m["sender_open_id"] != self_open_id
                is_p2p_or_at = bool(
                    chat_info and (chat_info.get("chat_mode") == "p2p" or m.get("is_mention_me"))
                )
                if not (is_recent_24h and is_other and is_p2p_or_at):
                    continue
            await self._dispatch_fast_event_track(m)

        if processed > 0 and cfg.get("source_mode") == "lark_cli":
            self._export_engagement_snapshot()

        # 真实飞书群首次灌入历史消息后，立即触发一次首屏增量汇总，无需苦等 3 分钟
        if initial_backfill_groups and cfg.get("source_mode") == "lark_cli":
            asyncio.create_task(self.run_dirty_digest_sweep(force=True))

        if await self.followups.tick():
            await self.broadcast("tasks_updated", {})
        if self._semantic_job is None or self._semantic_job.done():
            self._semantic_job = asyncio.create_task(self._check_semantic_followups())
        return processed

    async def _check_semantic_followups(self):
        if await self.followups.tick_semantic():
            await self.broadcast("tasks_updated", {})
        if await self.followups.resume_available_notifications():
            await self.broadcast("tasks_updated", {})

    def _export_engagement_snapshot(self) -> None:
        try:
            import os
            base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
            snap_path = os.path.join(base_dir, "frontend", "engagement_snapshot.json")
            boards = self.db.list_live_boards()
            snap = {
                b["chat_id"]: {
                    "mention_me_count": b.get("mention_me_count", 0),
                    "my_speak_count": b.get("my_speak_count", 0),
                    "engagement_score": b.get("engagement_score", 0),
                }
                for b in boards
            }
            with open(snap_path, "w", encoding="utf-8") as f:
                json.dump(snap, f, ensure_ascii=False)
        except Exception:
            pass

    # -------------------- 2. Fast Event Track (私聊 / @我 / 关注同事 / 关注任务) --------------------
    async def _dispatch_fast_event_track(self, msg: Dict[str, Any]) -> None:
        chat = self.db.get_chat(msg["chat_id"])
        if not chat or not chat.get("enable_event_track"):
            return
        now = now_ms()
        if chat.get("snooze_until_ms", 0) > now:
            return

        # 排除自己发出的消息，只提醒别人发来的消息
        self_open_id, _ = self.adapter.get_self_identity()
        if self_open_id and msg["sender_open_id"] == self_open_id:
            return

        direct_alerted = False

        # Track A1: 指定关注同事 0s 直通（15s 同人连发原地合并）
        persons = self.db.list_watch_persons()
        for p in persons:
            id_match = bool(p.get("target_open_id")) and p["target_open_id"] == msg["sender_open_id"]
            name_match = bool(p.get("target_name")) and p["target_name"] == msg["sender_name"]
            if not (id_match or name_match):
                continue
            if p.get("snooze_until_ms", 0) > now:
                continue
            scoped = p.get("scoped_chat_ids") or []
            if scoped and msg["chat_id"] not in scoped:
                continue
            work_only = p.get("filter_mode") == "WORK_ONLY"
            if is_trivial_or_noise(msg["clean_text"], work_only=work_only):
                continue

            burst_key = f"{msg['chat_id']}::{msg['sender_open_id']}"
            cached = self._person_burst_cache.get(burst_key)
            if cached and cached[1] > now:
                updated_alert = self.db.merge_alert_in_place(
                    alert_id=cached[0],
                    appended_text=msg["clean_text"],
                    new_msg_id=msg["message_id"],
                )
                if updated_alert:
                    self._person_burst_cache[burst_key] = (cached[0], now + 15_000)
                    self._push_ntfy_async(updated_alert, is_merge=True)
                    await self.broadcast(
                        "alert_merged",
                        {
                            "alert": updated_alert,
                            "silent_ring": True,
                            "metrics": self.db.get_dashboard_metrics(),
                        },
                    )
                direct_alerted = True
                break
            else:
                bound_tasks = self.db.get_tasks_for_chat(msg["chat_id"])
                linked_tid = bound_tasks[0]["task_id"] if bound_tasks else None
                alert = self.db.insert_alert(
                    source_type="WATCH_PERSON",
                    rule_ref_id=p["target_open_id"],
                    task_id=linked_tid,
                    chat_id=msg["chat_id"],
                    chat_name=chat["chat_name"],
                    sender_name=msg["sender_name"],
                    priority=0,
                    change_type="KEY_PERSON_MSG",
                    headline=f"{msg['sender_name']}：{msg['clean_text'][:120]}",
                    detail_note=f"关注同事 · {chat['chat_name']}",
                    evidence_msg_ids=[msg["message_id"]],
                    src_msg_time_ms=msg["create_time_ms"],
                )
                self._person_burst_cache[burst_key] = (alert["alert_id"], now + 15_000)
                self._push_ntfy_async(alert, is_merge=False)
                await self.broadcast(
                    "alert_created",
                    {
                        "alert": alert,
                        "silent_ring": False,
                        "metrics": self.db.get_dashboard_metrics(),
                    },
                )
                direct_alerted = True
                break

        # Track A2: 所有「对方发来的 1v1 私聊」与「群内被 @自己 / @所有人」自动进重点提醒！
        is_p2p = chat.get("chat_mode") == "p2p"
        is_at_me = bool(msg.get("is_mention_me"))
        if not direct_alerted and (is_p2p or is_at_me) and not is_trivial_or_noise(msg["clean_text"]):
            burst_key = f"dm_at::{msg['chat_id']}::{msg['sender_open_id']}"
            cached = self._person_burst_cache.get(burst_key)
            if cached and cached[1] > now:
                updated_alert = self.db.merge_alert_in_place(
                    alert_id=cached[0],
                    appended_text=msg["clean_text"],
                    new_msg_id=msg["message_id"],
                )
                if updated_alert:
                    self._person_burst_cache[burst_key] = (cached[0], now + 20_000)
                    await self.broadcast(
                        "alert_merged",
                        {
                            "alert": updated_alert,
                            "silent_ring": True,
                            "metrics": self.db.get_dashboard_metrics(),
                        },
                    )
            else:
                tag_prefix = "[私聊]" if is_p2p else "[@我]"
                headline = (
                    f"{tag_prefix} {msg['sender_name']}：{msg['clean_text'][:120]}"
                    if is_p2p
                    else f"{tag_prefix} {msg['sender_name']}：{msg['clean_text'][:120]}"
                )
                alert = self.db.insert_alert(
                    source_type="DIRECT_P2P" if is_p2p else "MENTION_ME",
                    rule_ref_id=msg["sender_open_id"],
                    task_id=None,
                    chat_id=msg["chat_id"],
                    chat_name=chat["chat_name"],
                    sender_name=msg["sender_name"],
                    priority=0,
                    change_type="DIRECT_MSG" if is_p2p else "MENTION_ME",
                    headline=headline,
                    detail_note="私聊直达" if is_p2p else "群内提及你",
                    evidence_msg_ids=[msg["message_id"]],
                    src_msg_time_ms=msg["create_time_ms"],
                )
                self._person_burst_cache[burst_key] = (alert["alert_id"], now + 20_000)
                self._push_ntfy_async(alert, is_merge=False)
                await self.broadcast(
                    "alert_created",
                    {
                        "alert": alert,
                        "silent_ring": False,
                        "metrics": self.db.get_dashboard_metrics(),
                    },
                )

        # Track B: Watched Task 8s Sliding Merge Window
        if msg.get("is_noise") or is_trivial_or_noise(msg["clean_text"]):
            return
        candidate_tasks = self.db.get_tasks_for_chat(msg["chat_id"])
        if not candidate_tasks:
            return

        cid = msg["chat_id"]
        self._task_buffers.setdefault(cid, []).append(msg)
        # Reset or start sliding merge timer so rapid consecutive split sentences coalesce cleanly
        old_timer = self._task_timers.get(cid)
        if old_timer and not old_timer.done():
            old_timer.cancel()

        win_sec = float(self.db.get_config().get("task_window_sec", 8))
        self._task_timers[cid] = asyncio.create_task(self._flush_task_window_after(cid, win_sec))
        await self.broadcast(
            "task_window_buffering",
            {
                "chat_id": cid,
                "chat_name": chat["chat_name"],
                "buffered_count": len(self._task_buffers[cid]),
                "window_sec": win_sec,
            },
        )

    async def _flush_task_window_after(self, chat_id: str, delay_sec: float) -> None:
        try:
            await asyncio.sleep(delay_sec)
        except asyncio.CancelledError:
            return
        await self.flush_task_window_now(chat_id)

    async def flush_task_window_now(self, chat_id: str) -> List[Dict[str, Any]]:
        batch = self._task_buffers.pop(chat_id, [])
        self._task_timers.pop(chat_id, None)
        if not batch:
            return []

        chat = self.db.get_chat(chat_id)
        if not chat:
            return []
        tasks = self.db.get_tasks_for_chat(chat_id)
        loop = asyncio.get_running_loop()
        created_alerts: List[Dict[str, Any]] = []

        for task in tasks:
            negs = self.db.get_negative_feedbacks(task["task_id"], task["task_id"])
            diff = await loop.run_in_executor(
                None,
                self.analyzer.evaluate_task_state_diff,
                task,
                batch,
                negs,
            )
            if not diff:
                continue

            ev_ids = diff["evidence_msg_ids"]
            lead_msg = next((m for m in batch if m["message_id"] in ev_ids), batch[0])
            timeline_entry = {
                "time_ms": lead_msg["create_time_ms"],
                "chat_id": chat_id,
                "chat_name": chat["chat_name"],
                "change_type": diff["change_type"],
                "summary": diff["headline"],
                "evidence_msg_ids": ev_ids,
            }
            self.db.update_task_state_and_timeline(
                task_id=task["task_id"],
                new_snapshot=diff["updated_state_snapshot"],
                timeline_entry=timeline_entry,
            )

            alert = self.db.insert_alert(
                source_type="WATCH_TASK",
                rule_ref_id=task["task_id"],
                task_id=task["task_id"],
                chat_id=chat_id,
                chat_name=chat["chat_name"],
                sender_name=lead_msg["sender_name"],
                priority=task["priority"],
                change_type=diff["change_type"],
                headline=diff["headline"],
                detail_note=f"任务「{task['title']}」跨会话增量差分命中（合并 {len(batch)} 条上下文）",
                evidence_msg_ids=ev_ids,
                src_msg_time_ms=lead_msg["create_time_ms"],
            )
            created_alerts.append(alert)
            self._push_ntfy_async(alert, is_merge=False)
            await self.broadcast(
                "alert_created",
                {
                    "alert": alert,
                    "task_updated": task["task_id"],
                    "silent_ring": False,
                    "metrics": self.db.get_dashboard_metrics(),
                },
            )
        return created_alerts

    # -------------------- 3. 3-Minute Dirty-Flag Live Group Board --------------------
    async def _digest_board_loop(self) -> None:
        while self._running:
            cfg = self.db.get_config()
            interval = max(15.0, float(cfg.get("digest_interval_sec", 180)))
            await asyncio.sleep(interval)
            try:
                await self.run_dirty_digest_sweep(force=False)
            except Exception:
                pass

    async def run_dirty_digest_sweep(self, chat_id: Optional[str] = None, force: bool = False) -> Dict[str, Any]:
        """
        执行群聊活态态势增量维护：
        - Dirty-flag gate: dirty_msg_count == 0 直接跳过不调模型，仅刷新同步戳
        - Active-typing quiescence gate: 非强制模式下，若近 20s 仍在密集打字且距上次同步未超 5min，顺延 30s
        - JSON Patch apply: 局部新增/更新结论或闭环未决项，打上 [刚刚更新] 微标
        """
        cfg = self.db.get_config()
        quiescence_ms = int(cfg.get("quiescence_sec", 20)) * 1000
        now = now_ms()
        chats = [
            c
            for c in self.db.list_chats()
            if c["enable_digest_track"] and (chat_id is None or c["chat_id"] == chat_id)
        ]
        boards_map = {b["chat_id"]: b for b in self.db.list_live_boards()}
        loop = asyncio.get_running_loop()

        patched_chats: List[str] = []
        skipped_clean: List[str] = []
        deferred_typing: List[str] = []

        for c in chats:
            cid = c["chat_id"]
            if c["dirty_msg_count"] <= 0:
                self.db._exec(
                    "UPDATE monitored_chats SET board_synced_at_ms = ? WHERE chat_id = ?",
                    (now, cid),
                )
                skipped_clean.append(cid)
                continue

            if (
                not force
                and (now - c.get("last_valid_msg_at_ms", 0) < quiescence_ms)
                and (now - c.get("board_synced_at_ms", 0) < 300_000)
            ):
                deferred_typing.append(cid)
                continue

            cur_board = boards_map.get(cid) or {"topics": [], "open_issues": []}
            cutoff_24h = now - 24 * 3600 * 1000
            since_ms = max(c.get("board_synced_at_ms", 0), cutoff_24h)
            dirty_msgs = self.db.get_recent_messages(cid, since_ms=since_ms, limit=50)
            if not dirty_msgs and force:
                dirty_msgs = self.db.get_recent_messages(cid, since_ms=cutoff_24h, limit=30)

            if not dirty_msgs:
                self.db.apply_board_json_patch(cid, None, [])
                skipped_clean.append(cid)
                continue

            summary_line, patches = await loop.run_in_executor(
                None,
                self.analyzer.generate_board_json_patch,
                c["chat_name"],
                cur_board,
                dirty_msgs,
            )
            self.db.apply_board_json_patch(cid, summary_line, patches)
            patched_chats.append(cid)

        summary = {
            "patched_chats": patched_chats,
            "skipped_clean_chats": skipped_clean,
            "deferred_active_typing_chats": deferred_typing,
            "boards": self.db.list_live_boards(),
            "metrics": self.db.get_dashboard_metrics(),
        }
        await self.broadcast("boards_refreshed", summary)
        return summary

    # -------------------- 4. 6-Wave Interactive Live Demo Scenario --------------------
    def reset_simulator(self) -> bool:
        if self._scenario_running:
            return False
        for timer in self._task_timers.values():
            timer.cancel()
        self._task_timers.clear()
        self._task_buffers.clear()
        self._person_burst_cache.clear()
        self.adapter.clear_simulated_messages()
        self.db.reset_demo_data()
        return True

    async def play_live_demo_scenario(self) -> Dict[str, Any]:
        if self._scenario_running:
            return {"started": False, "reason": "实战演练流正在播放中"}
        self._scenario_running = True

        async def _runner() -> None:
            try:
                await self.broadcast("scenario_status", {"running": True, "step": "1/6 · 关注同事连发两条消息，合并成一条提醒"})
                self.adapter.enqueue_simulated_message(
                    chat_id="oc_p2p_zhang",
                    sender_open_id="ou_vp_zhang",
                    sender_name="张总监",
                    sender_role="技术VP",
                    text="小林，架构委员会临时加了一项要求：网关 V2.4 上线前必须附上峰值 8000 QPS 的压测报告。",
                )
                await self.run_poll_cycle_once()
                await asyncio.sleep(2.2)

                # Second burst sentence from Director Zhang within 15s -> merges into same card without double chime!
                self.adapter.enqueue_simulated_message(
                    chat_id="oc_p2p_zhang",
                    sender_open_id="ou_vp_zhang",
                    sender_name="张总监",
                    sender_role="技术VP",
                    text="另外华东客户对账状态码兼容方案今天下班前也给我个准信。",
                )
                await self.run_poll_cycle_once()
                await asyncio.sleep(2.5)

                await self.broadcast("scenario_status", {"running": True, "step": "2/6 · 「收到」和闲聊自动过滤"})
                self.adapter.enqueue_simulated_message(
                    chat_id="oc_water_daily",
                    sender_open_id="ou_member_x",
                    sender_name="小周",
                    sender_role="前端开发",
                    text="下午茶生椰拿铁拼单最后 2 杯 +1",
                )
                self.adapter.enqueue_simulated_message(
                    chat_id="oc_pay_v24",
                    sender_open_id="ou_member_x",
                    sender_name="小周",
                    sender_role="前端开发",
                    text="收到",
                )
                await self.run_poll_cycle_once()
                await asyncio.sleep(2.0)

                await self.broadcast("scenario_status", {"running": True, "step": "3/6 · 压测遇到阻塞，合并群内补充消息后提醒"})
                m1 = self.adapter.enqueue_simulated_message(
                    chat_id="oc_pay_v24",
                    sender_open_id="ou_chen_dev",
                    sender_name="陈工",
                    sender_role="后端架构",
                    text="刚启动网关 V2.4 沙箱流量预热发现报错了",
                )
                await self.run_poll_cycle_once()
                await asyncio.sleep(1.5)

                self.adapter.enqueue_simulated_message(
                    chat_id="oc_pay_v24",
                    sender_open_id="ou_chen_dev",
                    sender_name="陈工",
                    sender_role="后端架构",
                    text="银联沙箱双向 TLS 证书今天中午刚刚过期，全链路压测被卡住阻塞了！",
                    thread_id="omt_pay_cert",
                    parent_id=m1["message_id"],
                )
                await self.run_poll_cycle_once()
                # Wait for the 8s sliding task merge window to fire naturally!
                await asyncio.sleep(8.8)

                await self.broadcast("scenario_status", {"running": True, "step": "4/6 · 同一关注任务在另一群有新进展"})
                self.adapter.enqueue_simulated_message(
                    chat_id="oc_vip_delivery",
                    sender_open_id="ou_pm_lin",
                    sender_name="林产品",
                    sender_role="交付PM",
                    text="和客户确认了，对账导出 CSV 确认保留旧版逆向退款状态码兼容映射；最终私有化部署包提交时间顺延改到下周一上午 10:00。",
                )
                await self.run_poll_cycle_once()
                await asyncio.sleep(8.8)

                await self.broadcast("scenario_status", {"running": True, "step": "5/6 · 运维回复已修复，提醒阻塞解除"})
                self.adapter.enqueue_simulated_message(
                    chat_id="oc_pay_v24",
                    sender_open_id="ou_ops_zhao",
                    sender_name="赵运维",
                    sender_role="SRE运维",
                    text="银联沙箱网关新证书刚刚已替换续期好了，健康检查全部绿灯，15:00 正式恢复压测！",
                    thread_id="omt_pay_cert",
                    parent_id=m1["message_id"],
                )
                await self.run_poll_cycle_once()
                await asyncio.sleep(8.8)

                await self.broadcast("scenario_status", {"running": True, "step": "6/6 · 自动更新各群汇总"})
                await self.run_dirty_digest_sweep(force=True)
                await self.broadcast("scenario_status", {"running": False, "step": "演示完成 · 可点开提醒或群聊汇总，核对原消息。"})
            except Exception:
                await self.broadcast("scenario_status", {"running": False, "step": "演示中断，请重置后重试。"})
                raise
            finally:
                self._scenario_running = False

        asyncio.create_task(_runner())
        return {"started": True}
