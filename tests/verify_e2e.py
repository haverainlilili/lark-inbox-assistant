"""
工作消息助手 - 端到端全功能自动化验收测试套件
验证全部 9 项核心能力（自动兼容无网络沙箱环境与常规本地端口环境）：
1. 服务初始化、静态资源托管（HTML / CSS / JS）与初始种子快照完整性
2. SSE (/api/events/stream) 实时事件流帧格式与异步广播连通性
3. L0 水群与寒暄噪声静默拦截（dirty_msg_count 保持 0）
4. 指定关注人员 0s 直通提醒 + 15s 同人连发原地合并更新（merged_count == 2）
5. 指定关注任务跨断句与楼中楼合并窗状态差分（BLOCKER_NEW）及原文证据绑定
6. 原消息证据链抽屉上下文切片与楼中楼引用还原
7. 阻塞解除演进 + 3 分钟脏标记 JSON Patch 群聊活态更新（跳过安静水群、闭环未决项、打 [刚刚更新] 标记）
8. 三态反馈闭环（KNOWN / IRRELEVANT 负样本抑制 / SNOOZE）与未决问题一键升级实时任务
9. 6 波跨群实战流剧本异步推演完整性验证
"""

from __future__ import annotations

import asyncio
import json
import os
import sys

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT_DIR)

from backend.server import AsyncCockpitServer


class MockStreamWriter:
    def __init__(self) -> None:
        self.buffer = bytearray()
        self._closing = False

    def write(self, data: bytes) -> None:
        self.buffer.extend(data)

    async def drain(self) -> None:
        return None

    def is_closing(self) -> bool:
        return self._closing

    def close(self) -> None:
        self._closing = True


async def run_all_checks() -> None:
    test_db_path = os.path.join(ROOT_DIR, "data", "e2e_verify.sqlite3")
    test_cfg_path = os.path.join(ROOT_DIR, "data", "e2e_cfg.json")
    if os.path.exists(test_db_path):
        os.remove(test_db_path)
    os.makedirs(os.path.dirname(test_cfg_path), exist_ok=True)
    with open(test_cfg_path, "w", encoding="utf-8") as f:
        json.dump({"llm": {"enabled": False}, "feishu": {"source_mode": "simulator"}}, f)
    os.environ["WMA_CONFIG_PATH"] = test_cfg_path

    frontend_dir = os.path.join(ROOT_DIR, "frontend")
    srv = AsyncCockpitServer(db_path=test_db_path, frontend_dir=frontend_dir, host="127.0.0.1", port=18799)
    try:
        await srv.start()
    except PermissionError:
        # Sandboxed CI environment without socket bind permission: start background pipeline directly
        await srv.pipeline.start()

    try:
        # 1. Verify raw HTTP wire handler serving index.html, styles.css, app.js & /api/bootstrap
        for asset_path, expected_marker in [
            ("/", "工作消息助手"),
            ("/styles.css", ".context-drawer"),
            ("/app.js", "EventSource"),
        ]:
            reader = asyncio.StreamReader()
            reader.feed_data(f"GET {asset_path} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n".encode("utf-8"))
            reader.feed_eof()
            writer = MockStreamWriter()
            await srv._handle_client(reader, writer)
            resp_txt = writer.buffer.decode("utf-8")
            assert "200 OK" in resp_txt and expected_marker in resp_txt, f"静态资源 {asset_path} 响应异常"

        st, boot = await srv._route_api("GET", "/api/bootstrap", {}, b"")
        assert st == 200 and boot["ok"] is True
        assert len(boot["chats"]) == 5
        assert len(boot["tasks"]) == 2
        assert len(boot["persons"]) == 2
        print("[PASS 1/9] HTTP 协议栈、前端三件套托管与初始五大模块种子数据校验通过")

        # 2. SSE pub/sub queue verification
        sse_q = srv.pipeline.subscribe_sse()
        await srv.pipeline.broadcast("ping_check", {"hello": "cockpit"})
        pkt = await asyncio.wait_for(sse_q.get(), timeout=2.0)
        assert pkt["type"] == "ping_check"
        srv.pipeline.unsubscribe_sse(sse_q)
        print("[PASS 2/9] SSE 实时事件流广播通道校验通过")

        # 3. L0 Noise Filter verification
        await srv._route_api(
            "POST",
            "/api/simulate/message",
            {},
            json.dumps(
                {
                    "chat_id": "oc_water_daily",
                    "sender_open_id": "ou_member_x",
                    "sender_name": "小周",
                    "sender_role": "前端",
                    "text": "+1",
                    "flush_task_window_immediately": True,
                }
            ).encode("utf-8"),
        )
        _, boot2 = await srv._route_api("GET", "/api/bootstrap", {}, b"")
        water = [c for c in boot2["chats"] if c["chat_id"] == "oc_water_daily"][0]
        assert water["dirty_msg_count"] == 0, "寒暄噪声不应增加群脏标记计数"
        print("[PASS 3/9] L0 水群与寒暄噪声毫秒级静默过滤校验通过")

        # 4. Watched Person 0s Direct Pass + 15s In-Place Anti-Burst Merge
        await srv._route_api(
            "POST",
            "/api/simulate/message",
            {},
            json.dumps(
                {
                    "chat_id": "oc_p2p_zhang",
                    "sender_open_id": "ou_vp_zhang",
                    "sender_name": "张总监",
                    "sender_role": "技术VP",
                    "text": "网关压测报告发我一份",
                }
            ).encode("utf-8"),
        )
        await srv._route_api(
            "POST",
            "/api/simulate/message",
            {},
            json.dumps(
                {
                    "chat_id": "oc_p2p_zhang",
                    "sender_open_id": "ou_vp_zhang",
                    "sender_name": "张总监",
                    "sender_role": "技术VP",
                    "text": "顺便附带峰值延迟分位数据",
                }
            ).encode("utf-8"),
        )
        _, boot3 = await srv._route_api("GET", "/api/bootstrap", {}, b"")
        p_alert = [a for a in boot3["alerts"] if a["source_type"] == "WATCH_PERSON"][0]
        assert p_alert["merged_count"] == 2
        assert len(p_alert["evidence_msg_ids"]) == 2
        print("[PASS 4/9] 关键人物直通提醒与 15 秒同人连发原地合并（免连响）校验通过")

        # 5. Watched Task Sliding Window Coalescing & State-Diff (BLOCKER_NEW)
        _, m1_res = await srv._route_api(
            "POST",
            "/api/simulate/message",
            {},
            json.dumps(
                {
                    "chat_id": "oc_pay_v24",
                    "sender_open_id": "ou_chen_dev",
                    "sender_name": "陈工",
                    "sender_role": "后端",
                    "text": "网关 V2.4 沙箱流量预热报错",
                    "flush_task_window_immediately": False,
                }
            ).encode("utf-8"),
        )
        await srv._route_api(
            "POST",
            "/api/simulate/message",
            {},
            json.dumps(
                {
                    "chat_id": "oc_pay_v24",
                    "sender_open_id": "ou_chen_dev",
                    "sender_name": "陈工",
                    "sender_role": "后端",
                    "text": "银联测试证书过期，压测被卡住阻塞了！",
                    "thread_id": "omt_test_1",
                    "parent_id": m1_res["message"]["message_id"],
                    "flush_task_window_immediately": True,
                }
            ).encode("utf-8"),
        )
        _, boot4 = await srv._route_api("GET", "/api/bootstrap", {}, b"")
        t_alerts = [a for a in boot4["alerts"] if a["source_type"] == "WATCH_TASK"]
        blocker_alert = [a for a in t_alerts if a["change_type"] == "BLOCKER_NEW"][0]
        assert len(blocker_alert["evidence_msg_ids"]) >= 2
        print("[PASS 5/9] 指定任务跨断句与楼中楼合并窗状态差分及原文证据绑定校验通过")

        # 6. Source Context Drawer Verification
        _, ctx = await srv._route_api(
            "GET",
            "/api/context",
            {"chat_id": ["oc_pay_v24"], "evidence_ids": [",".join(blocker_alert["evidence_msg_ids"])]},
            b"",
        )
        highlighted = [m for m in ctx["messages"] if m["is_evidence"]]
        assert len(highlighted) == len(blocker_alert["evidence_msg_ids"])
        assert any(m.get("reply_preview") for m in highlighted)
        print("[PASS 6/9] 右侧原消息证据链抽屉上下文切片与楼中楼引用还原校验通过")

        # 7. Blocker Resolution + Dirty-Flag JSON Patch Live Group Board
        await srv._route_api(
            "POST",
            "/api/simulate/message",
            {},
            json.dumps(
                {
                    "chat_id": "oc_pay_v24",
                    "sender_open_id": "ou_ops_zhao",
                    "sender_name": "赵运维",
                    "sender_role": "SRE",
                    "text": "沙箱新证书已续期好了，压测入口放通了，马上恢复压测！",
                    "flush_task_window_immediately": True,
                }
            ).encode("utf-8"),
        )
        _, digest_res = await srv._route_api("POST", "/api/boards/refresh", {}, b"{}")
        assert "oc_pay_v24" in digest_res["patched_chats"]
        assert "oc_water_daily" in digest_res["skipped_clean_chats"]
        pay_board = [b for b in digest_res["boards"] if b["chat_id"] == "oc_pay_v24"][0]
        assert any(i["status"] == "RESOLVED" for i in pay_board["open_issues"])
        assert any(t["just_updated"] for t in pay_board["topics"])
        evidence = pay_board["topics"][0]["evidence_msg_ids"]
        duplicate_titles = ["手环篮球任务测试招募", "手环篮球数据测试招募", "手环篮球测试招募"]
        patches = [
            {
                "op": "ADD_TOPIC",
                "topic_title": title,
                "conclusion": "周五晚在篮球场测试",
                "evidence_msg_ids": evidence,
                "_replace_all": True,
            }
            for title in [*duplicate_titles, "下周发布排期"]
        ]
        merged_board = srv.db.apply_board_json_patch("oc_pay_v24", "", patches)
        assert len(merged_board["topics"]) == 2, "同一公告的重复改写只占一条，独立事项仍保留"
        merged_topic = next(t for t in merged_board["topics"] if t["topic_title"] in duplicate_titles)
        assert merged_topic["evidence_msg_ids"] == evidence
        chat_id = merged_board["chat_id"]
        through_ms = merged_board["read_cursor_ms"]
        assert merged_board["is_unread"] and through_ms > 0
        status, _ = await srv._route_api(
            "POST", "/api/boards/read-state", {},
            json.dumps({"chat_id": chat_id, "through_ms": through_ms}).encode(),
        )
        assert status == 200 and not srv.db.apply_board_json_patch(chat_id, "", patches)["is_unread"]
        newer_id = "om_read_state_update"
        srv.db.insert_message_raw(
            newer_id, chat_id, None, None, None, "ou_demo", "测试同事", "",
            "时间调整到周六上午", 0, through_ms + 1,
        )
        updated_board = srv.db.apply_board_json_patch(chat_id, "", [{
            **patches[0], "conclusion": "时间调整到周六上午", "evidence_msg_ids": [newer_id],
        }])
        assert updated_board["is_unread"] and updated_board["read_cursor_ms"] == through_ms + 1
        await srv._route_api(
            "POST", "/api/boards/read-state", {},
            json.dumps({"chat_id": chat_id, "through_ms": through_ms}).encode(),
        )
        boards = srv.db.list_live_boards()
        assert next(b for b in boards if b["chat_id"] == chat_id)["is_unread"]
        assert [b["is_unread"] for b in boards] == sorted((b["is_unread"] for b in boards), reverse=True)
        marks = [
            {"chat_id": b["chat_id"], "through_ms": through_ms if b["chat_id"] == chat_id else b["read_cursor_ms"]}
            for b in boards if b["is_unread"]
        ]
        assert len(marks) > 1
        status, marked = await srv._route_api(
            "POST", "/api/boards/read-state", {}, json.dumps({"boards": marks}).encode(),
        )
        assert status == 200 and marked["updated"] == len(marks)
        unread = [b["chat_id"] for b in srv.db.list_live_boards() if b["is_unread"]]
        assert unread == [chat_id], "批量已读保留点击后出现的新汇总"
        print("[PASS 7/9] 3 分钟脏标记跳过水群与 JSON Patch 增量闭环未决项校验通过")

        # 8. 3-State Feedback + Negative Sample Suppression
        _, fb_known = await srv._route_api(
            "POST",
            "/api/alerts/feedback",
            {},
            json.dumps({"alert_id": blocker_alert["alert_id"], "action": "KNOWN"}).encode("utf-8"),
        )
        assert fb_known["alert"]["feedback_state"] == "KNOWN"

        # Test IRRELEVANT negative feedback suppressing repeated identical message
        _, extra_res = await srv._route_api(
            "POST",
            "/api/simulate/message",
            {},
            json.dumps(
                {
                    "chat_id": "oc_vip_delivery",
                    "sender_open_id": "ou_fin_sun",
                    "sender_name": "孙实施",
                    "sender_role": "顾问",
                    "text": "华东客户测试机磁盘空间告警阻塞演示导入",
                    "flush_task_window_immediately": True,
                }
            ).encode("utf-8"),
        )
        _, boot_neg = await srv._route_api("GET", "/api/bootstrap", {}, b"")
        vip_alert = [a for a in boot_neg["alerts"] if a["chat_id"] == "oc_vip_delivery"][0]
        await srv._route_api(
            "POST",
            "/api/alerts/feedback",
            {},
            json.dumps({"alert_id": vip_alert["alert_id"], "action": "IRRELEVANT"}).encode("utf-8"),
        )
        alerts_cnt_before = len(srv.db.list_alerts())
        await srv._route_api(
            "POST",
            "/api/simulate/message",
            {},
            json.dumps(
                {
                    "chat_id": "oc_vip_delivery",
                    "sender_open_id": "ou_fin_sun",
                    "sender_name": "孙实施",
                    "sender_role": "顾问",
                    "text": "华东客户测试机磁盘空间告警阻塞演示导入",
                    "flush_task_window_immediately": True,
                }
            ).encode("utf-8"),
        )
        alerts_cnt_after = len(srv.db.list_alerts())
        assert alerts_cnt_after == alerts_cnt_before, "标记不相关后同类消息应被负样本抑制"
        print("[PASS 8/9] 三态反馈闭环与「不相关」负样本抑制重发机制校验通过")

        # 9. Dual-Track Link: Promote Open Issue on Live Board to Watched Task
        vip_board = [b for b in digest_res["boards"] if b["chat_id"] == "oc_vip_delivery"][0]
        open_iss = vip_board["open_issues"][0]
        _, promoted = await srv._route_api(
            "POST",
            "/api/tasks",
            {},
            json.dumps(
                {
                    "title": open_iss["title"][:30],
                    "keywords": ["对账", "CSV", "退款状态码"],
                    "priority": 1,
                    "chat_ids": ["oc_vip_delivery"],
                    "from_board_chat_id": "oc_vip_delivery",
                    "from_issue_id": open_iss["issue_id"],
                }
            ).encode("utf-8"),
        )
        assert promoted["ok"] is True
        vip_after = [b for b in promoted["boards"] if b["chat_id"] == "oc_vip_delivery"][0]
        assert vip_after["open_issues"][0]["linked_task_id"] == promoted["task"]["task_id"]
        print("[PASS 9/9] 群聊未决问题一键升级为跨会话实时盯防任务联动校验通过")

        # Older individual reminders and bursts must share a single private-conversation card.
        _, dm_boot = await srv._route_api("GET", "/api/bootstrap", {}, b"")
        chat_id = "oc_p2p_zhang"
        raw_dm = [a for a in dm_boot["alerts"] if a["chat_id"] == chat_id and a["feedback_state"] == "UNREAD"]
        cards = [a for a in dm_boot["inbox_cards"] if a["chat_id"] == chat_id]
        assert len(raw_dm) > 1 and len(cards) == 1
        card = cards[0]
        assert len(card["summary_points"]) <= 3 and len(card["evidence_msg_ids"]) >= 2
        assert set(card["evidence_msg_ids"]) == {mid for a in raw_dm for mid in a["evidence_msg_ids"]}
        latest_id = raw_dm[0]["alert_id"]
        srv.db.merge_alert_in_place(latest_id, "请周六上午确认压测时间", "om_dm_update")
        _, updated = await srv._route_api(
            "POST", "/api/alerts/feedback", {},
            json.dumps({"alert_versions": card["alert_versions"], "action": "KNOWN"}).encode(),
        )
        assert updated["updated"] == len(raw_dm) - 1
        assert srv.db.get_alert(latest_id)["feedback_state"] == "UNREAD"
        srv.db.apply_alert_feedback(latest_id, "KNOWN")
        reopened = srv.db.merge_alert_in_place(latest_id, "请带上最新版报告", "om_dm_update_2")
        assert reopened["feedback_state"] == "UNREAD"
        print("[PASS] 私聊跨批次归并、批量已读与新消息防误读校验通过")
        print("\n=== ALL 9 END-TO-END CHECKS PASSED SUCCESSFULLY ===")
    finally:
        await srv.stop()
        if os.path.exists(test_db_path):
            os.remove(test_db_path)


if __name__ == "__main__":
    asyncio.run(run_all_checks())
