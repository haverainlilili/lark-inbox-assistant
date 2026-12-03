"""
SQLite (WAL) 存储底座与数据契约实现
对齐《工作消息助手产品功能与技术架构设计文档》第 6 章表结构设计
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
import uuid
from difflib import SequenceMatcher
from typing import Any, Dict, List, Optional

from .analyzer import summarize_private_reminders


def now_ms() -> int:
    return int(time.time() * 1000)


class Database:
    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
        self.init_schema()

    def _query(self, sql: str, params: tuple = ()) -> List[Dict[str, Any]]:
        with self._lock:
            cur = self._conn.execute(sql, params)
            return [dict(r) for r in cur.fetchall()]

    def _query_one(self, sql: str, params: tuple = ()) -> Optional[Dict[str, Any]]:
        rows = self._query(sql, params)
        return rows[0] if rows else None

    def _exec(self, sql: str, params: tuple = ()) -> int:
        with self._lock:
            cur = self._conn.execute(sql, params)
            self._conn.commit()
            return cur.rowcount

    def init_schema(self) -> None:
        ddl = """
        CREATE TABLE IF NOT EXISTS system_config (
            key         TEXT PRIMARY KEY,
            value_json  TEXT NOT NULL,
            updated_at  INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS monitored_chats (
            chat_id                 TEXT PRIMARY KEY,
            chat_mode               TEXT NOT NULL, -- 'group' | 'p2p' | 'topic'
            chat_name               TEXT NOT NULL,
            avatar_tag              TEXT NOT NULL DEFAULT '群',
            member_count            INTEGER NOT NULL DEFAULT 2,
            enable_event_track      INTEGER NOT NULL DEFAULT 1,
            enable_digest_track     INTEGER NOT NULL DEFAULT 1,
            last_message_id         TEXT,
            last_msg_create_time_ms INTEGER NOT NULL DEFAULT 0,
            dirty_msg_count         INTEGER NOT NULL DEFAULT 0,
            last_valid_msg_at_ms    INTEGER NOT NULL DEFAULT 0,
            board_synced_at_ms      INTEGER NOT NULL DEFAULT 0,
            board_read_through_ms   INTEGER NOT NULL DEFAULT 0,
            snooze_until_ms         INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS messages_store (
            message_id       TEXT PRIMARY KEY,
            chat_id          TEXT NOT NULL,
            thread_id        TEXT,
            root_id          TEXT,
            parent_id        TEXT,
            sender_open_id   TEXT NOT NULL,
            sender_name      TEXT NOT NULL,
            sender_role      TEXT NOT NULL DEFAULT '',
            clean_text       TEXT NOT NULL,
            is_noise         INTEGER NOT NULL DEFAULT 0,
            is_mention_me    INTEGER NOT NULL DEFAULT 0,
            create_time_ms   INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_messages_chat_time
            ON messages_store (chat_id, create_time_ms ASC);

        CREATE TABLE IF NOT EXISTS watch_tasks (
            task_id               TEXT PRIMARY KEY,
            title                 TEXT NOT NULL,
            keywords_json         TEXT NOT NULL DEFAULT '[]',
            key_person_ids_json   TEXT NOT NULL DEFAULT '[]',
            priority              INTEGER NOT NULL DEFAULT 1, -- 0:P0, 1:P1, 2:P2
            watch_conditions_json TEXT NOT NULL DEFAULT '[]',
            state_snapshot_json   TEXT NOT NULL DEFAULT '{}',
            timeline_json         TEXT NOT NULL DEFAULT '[]',
            status                TEXT NOT NULL DEFAULT 'ACTIVE',
            snooze_until_ms       INTEGER NOT NULL DEFAULT 0,
            updated_at_ms         INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS task_chat_bindings (
            task_id  TEXT NOT NULL REFERENCES watch_tasks(task_id) ON DELETE CASCADE,
            chat_id  TEXT NOT NULL,
            PRIMARY KEY (task_id, chat_id)
        );

        CREATE TABLE IF NOT EXISTS watch_persons (
            person_rule_id       TEXT PRIMARY KEY,
            target_open_id       TEXT NOT NULL UNIQUE,
            target_name          TEXT NOT NULL,
            target_role          TEXT NOT NULL DEFAULT '',
            filter_mode          TEXT NOT NULL DEFAULT 'NON_TRIVIAL', -- 'NON_TRIVIAL' | 'WORK_ONLY'
            scoped_chat_ids_json TEXT NOT NULL DEFAULT '[]',          -- empty = all authorized chats
            snooze_until_ms      INTEGER NOT NULL DEFAULT 0,
            created_at_ms        INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS event_alerts (
            alert_id             TEXT PRIMARY KEY,
            source_type          TEXT NOT NULL, -- 'WATCH_PERSON' | 'WATCH_TASK'
            rule_ref_id          TEXT NOT NULL,
            task_id              TEXT,
            chat_id              TEXT NOT NULL,
            chat_name            TEXT NOT NULL,
            sender_name          TEXT NOT NULL,
            priority             INTEGER NOT NULL DEFAULT 1,
            change_type          TEXT NOT NULL,
            headline             TEXT NOT NULL,
            detail_note          TEXT NOT NULL DEFAULT '',
            evidence_msg_ids_json TEXT NOT NULL DEFAULT '[]',
            src_msg_time_ms      INTEGER NOT NULL,
            delivered_at_ms      INTEGER NOT NULL,
            delivery_latency_ms  INTEGER NOT NULL,
            merged_count         INTEGER NOT NULL DEFAULT 1,
            feedback_state       TEXT NOT NULL DEFAULT 'UNREAD', -- 'UNREAD'|'KNOWN'|'IRRELEVANT'|'SNOOZED'
            feedback_at_ms       INTEGER
        );
        CREATE INDEX IF NOT EXISTS idx_alerts_delivered
            ON event_alerts (delivered_at_ms DESC);

        CREATE TABLE IF NOT EXISTS task_negative_feedbacks (
            id                   INTEGER PRIMARY KEY AUTOINCREMENT,
            task_id              TEXT,
            rule_ref_id          TEXT,
            alert_headline       TEXT NOT NULL,
            raw_snippet          TEXT NOT NULL,
            suppressed_terms_json TEXT NOT NULL DEFAULT '[]',
            created_at_ms        INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS chat_live_boards (
            chat_id           TEXT PRIMARY KEY,
            summary_line      TEXT NOT NULL DEFAULT '',
            topics_json       TEXT NOT NULL DEFAULT '[]',
            open_issues_json  TEXT NOT NULL DEFAULT '[]',
            last_patched_at_ms INTEGER NOT NULL DEFAULT 0,
            patch_count       INTEGER NOT NULL DEFAULT 0
        );
        """
        with self._lock:
            self._conn.executescript(ddl)
            cols = {
                r["name"]
                for r in self._conn.execute("PRAGMA table_info(messages_store)").fetchall()
            }
            if "is_mention_me" not in cols:
                self._conn.execute(
                    "ALTER TABLE messages_store ADD COLUMN is_mention_me INTEGER NOT NULL DEFAULT 0"
                )
            chat_cols = {r["name"] for r in self._conn.execute("PRAGMA table_info(monitored_chats)")}
            if "board_read_through_ms" not in chat_cols:
                self._conn.execute(
                    "ALTER TABLE monitored_chats ADD COLUMN board_read_through_ms INTEGER NOT NULL DEFAULT 0"
                )
            self._conn.commit()

    # -------------------- Config --------------------
    @property
    def config_file_path(self) -> str:
        env_path = os.environ.get("WMA_CONFIG_PATH")
        if env_path:
            return env_path
        base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        return os.path.join(base_dir, "config.json")

    def _read_config_file(self) -> Dict[str, Any]:
        cpath = self.config_file_path
        if not os.path.isfile(cpath):
            return {}
        try:
            with open(cpath, "r", encoding="utf-8") as f:
                data = json.load(f)
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def get_config(self) -> Dict[str, Any]:
        defaults: Dict[str, Any] = {
            "source_mode": "simulator",  # 'simulator' | 'lark_cli'
            "feishu_user_token": "",
            "sync_chat_ids": [],
            "llm_enabled": False,
            "llm_base_url": os.environ.get("LLM_BASE_URL", ""),
            "llm_api_key": os.environ.get("LLM_API_KEY", ""),
            "llm_model": os.environ.get("LLM_MODEL", ""),
            "ntfy_topic_url": os.environ.get("NTFY_TOPIC_URL", ""),
            "poll_interval_sec": 3,
            "task_window_sec": 8,
            "digest_interval_sec": 180,
            "quiescence_sec": 20,
        }
        rows = self._query("SELECT key, value_json FROM system_config")
        for r in rows:
            try:
                defaults[r["key"]] = json.loads(r["value_json"])
            except Exception:
                pass

        # 热加载根目录 config.json（保存即生效，无需重启服务）
        file_cfg = self._read_config_file()
        llm_blk = file_cfg.get("llm") if isinstance(file_cfg.get("llm"), dict) else {}
        feishu_blk = file_cfg.get("feishu") if isinstance(file_cfg.get("feishu"), dict) else {}

        if llm_blk.get("base_url"):
            defaults["llm_base_url"] = str(llm_blk["base_url"]).strip()
        if llm_blk.get("api_key"):
            defaults["llm_api_key"] = str(llm_blk["api_key"]).strip()
        if llm_blk.get("model"):
            defaults["llm_model"] = str(llm_blk["model"]).strip()
        if defaults["llm_base_url"] and defaults["llm_api_key"] and defaults["llm_model"]:
            defaults["llm_enabled"] = bool(llm_blk.get("enabled", True))

        if feishu_blk.get("source_mode"):
            defaults["source_mode"] = str(feishu_blk["source_mode"]).strip()
        if isinstance(feishu_blk.get("sync_chat_ids"), list):
            defaults["sync_chat_ids"] = [str(x).strip() for x in feishu_blk["sync_chat_ids"] if str(x).strip()]
        for num_key in ("poll_interval_sec", "task_window_sec", "digest_interval_sec"):
            if feishu_blk.get(num_key) is not None:
                defaults[num_key] = feishu_blk[num_key]
        return defaults

    def update_config(self, patch: Dict[str, Any]) -> Dict[str, Any]:
        ts = now_ms()
        with self._lock:
            for k, v in patch.items():
                self._conn.execute(
                    """
                    INSERT INTO system_config(key, value_json, updated_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(key) DO UPDATE SET
                        value_json = excluded.value_json,
                        updated_at = excluded.updated_at
                    """,
                    (k, json.dumps(v, ensure_ascii=False), ts),
                )
            self._conn.commit()

        cpath = self.config_file_path
        if os.path.isfile(cpath):
            try:
                file_cfg = self._read_config_file()
                llm_blk = file_cfg.setdefault("llm", {})
                feishu_blk = file_cfg.setdefault("feishu", {})
                if "llm_enabled" in patch:
                    llm_blk["enabled"] = bool(patch["llm_enabled"])
                if "llm_base_url" in patch:
                    llm_blk["base_url"] = str(patch["llm_base_url"]).strip()
                if "llm_api_key" in patch and patch["llm_api_key"]:
                    llm_blk["api_key"] = str(patch["llm_api_key"]).strip()
                if "llm_model" in patch:
                    llm_blk["model"] = str(patch["llm_model"]).strip()
                if "source_mode" in patch:
                    feishu_blk["source_mode"] = str(patch["source_mode"]).strip()
                for num_key in ("poll_interval_sec", "task_window_sec", "digest_interval_sec"):
                    if num_key in patch:
                        feishu_blk[num_key] = patch[num_key]
                with open(cpath, "w", encoding="utf-8") as f:
                    json.dump(file_cfg, f, ensure_ascii=False, indent=2)
                    f.write("\n")
            except Exception:
                pass
        return self.get_config()

    # -------------------- Seed Initial Workspace --------------------
    DEMO_CHAT_IDS = (
        "oc_pay_v24",
        "oc_vip_delivery",
        "oc_ai_collab",
        "oc_p2p_zhang",
        "oc_water_daily",
    )

    def purge_demo_seed_data(self) -> int:
        """切换到真实飞书模式时，自动清理全部内置仿真群聊、假消息与演示提醒。"""
        placeholders = ",".join("?" for _ in self.DEMO_CHAT_IDS)
        with self._lock:
            cur = self._conn.execute(
                f"SELECT COUNT(*) AS c FROM monitored_chats WHERE chat_id IN ({placeholders})",
                self.DEMO_CHAT_IDS,
            )
            row = cur.fetchone()
            cnt = int(row["c"]) if row else 0
            if cnt == 0:
                return 0

            self._conn.execute(
                f"DELETE FROM task_chat_bindings WHERE chat_id IN ({placeholders})",
                self.DEMO_CHAT_IDS,
            )
            self._conn.execute(
                "DELETE FROM watch_tasks WHERE task_id NOT IN (SELECT DISTINCT task_id FROM task_chat_bindings)"
            )
            self._conn.execute(
                "DELETE FROM watch_persons WHERE target_open_id IN ('ou_vp_zhang', 'ou_pm_lin')"
            )
            self._conn.execute(
                f"DELETE FROM event_alerts WHERE chat_id IN ({placeholders})",
                self.DEMO_CHAT_IDS,
            )
            self._conn.execute(
                f"DELETE FROM chat_live_boards WHERE chat_id IN ({placeholders})",
                self.DEMO_CHAT_IDS,
            )
            self._conn.execute(
                f"DELETE FROM messages_store WHERE chat_id IN ({placeholders}) OR message_id LIKE 'om_seed_%' OR message_id LIKE 'om_sim_%'",
                self.DEMO_CHAT_IDS,
            )
            self._conn.execute(
                f"DELETE FROM monitored_chats WHERE chat_id IN ({placeholders})",
                self.DEMO_CHAT_IDS,
            )
            self._conn.commit()
            return cnt

    def ensure_seed_data(self) -> None:
        if self.get_config().get("source_mode") != "simulator":
            self.purge_demo_seed_data()
            return
        existing = self._query_one("SELECT COUNT(*) AS cnt FROM monitored_chats")
        if existing and existing["cnt"] > 0:
            return
        self.reset_demo_data()

    def reset_demo_data(self) -> None:
        t0 = now_ms() - 45 * 60 * 1000  # 45 minutes ago baseline
        with self._lock:
            for tbl in [
                "task_chat_bindings",
                "event_alerts",
                "task_negative_feedbacks",
                "chat_live_boards",
                "messages_store",
                "watch_tasks",
                "watch_persons",
                "monitored_chats",
            ]:
                self._conn.execute(f"DELETE FROM {tbl}")
            self._conn.commit()

        chats = [
            {
                "chat_id": "oc_pay_v24",
                "chat_mode": "group",
                "chat_name": "交易网关 V2.4 联调群",
                "avatar_tag": "研",
                "member_count": 28,
                "enable_event_track": 1,
                "enable_digest_track": 1,
            },
            {
                "chat_id": "oc_vip_delivery",
                "chat_mode": "group",
                "chat_name": "华东标杆客户私有化交付群",
                "avatar_tag": "客",
                "member_count": 19,
                "enable_event_track": 1,
                "enable_digest_track": 1,
            },
            {
                "chat_id": "oc_ai_collab",
                "chat_mode": "group",
                "chat_name": "AI 平台跨部门协同群",
                "avatar_tag": "协",
                "member_count": 42,
                "enable_event_track": 1,
                "enable_digest_track": 1,
            },
            {
                "chat_id": "oc_p2p_zhang",
                "chat_mode": "p2p",
                "chat_name": "张总监 · 技术VP（1v1 单聊）",
                "avatar_tag": "私",
                "member_count": 2,
                "enable_event_track": 1,
                "enable_digest_track": 0,
            },
            {
                "chat_id": "oc_water_daily",
                "chat_mode": "group",
                "chat_name": "研发中心下午茶拼单群",
                "avatar_tag": "水",
                "member_count": 86,
                "enable_event_track": 0,
                "enable_digest_track": 1,
            },
        ]
        for c in chats:
            self._exec(
                """
                INSERT INTO monitored_chats(
                    chat_id, chat_mode, chat_name, avatar_tag, member_count,
                    enable_event_track, enable_digest_track, board_synced_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    c["chat_id"],
                    c["chat_mode"],
                    c["chat_name"],
                    c["avatar_tag"],
                    c["member_count"],
                    c["enable_event_track"],
                    c["enable_digest_track"],
                    t0 + 25 * 60 * 1000,
                ),
            )

        # Seed historical baseline messages
        seed_msgs = [
            ("om_seed_001", "oc_pay_v24", None, None, None, "ou_chen_dev", "陈工", "后端架构", "今天上午完成了交易网关 V2.4 核心退款路由代码合并，准备下午 14:00 开始全链路压测。", 0, t0 + 1 * 60000),
            ("om_seed_002", "oc_pay_v24", None, None, None, "ou_qa_liu", "刘测试", "测试负责", "压测脚本和数据造数已经就绪，只等沙箱网关入口放通。", 0, t0 + 3 * 60000),
            ("om_seed_003", "oc_pay_v24", "omt_pay_t1", "om_seed_001", "om_seed_001", "ou_ops_zhao", "赵运维", "SRE运维", "压测监控面板已挂载 Grafana，QPS 阈值先按 8000 盯。", 0, t0 + 5 * 60000),
            ("om_seed_004", "oc_pay_v24", None, None, None, "ou_member_x", "小周", "前端开发", "收到", 1, t0 + 6 * 60000),
            ("om_seed_005", "oc_vip_delivery", None, None, None, "ou_pm_lin", "林产品", "交付PM", "华东客户私有化环境 K8s 底座昨天已验收通过，本周五需要给客户提交最终部署包与对账模块。", 0, t0 + 8 * 60000),
            ("om_seed_006", "oc_vip_delivery", None, None, None, "ou_fin_sun", "孙实施", "驻场顾问", "客户财务刚刚问了一个问题：新版对账导出 CSV 是否还兼容旧版逆向退款状态码？目前还没给准话。", 0, t0 + 11 * 60000),
            ("om_seed_007", "oc_ai_collab", None, None, None, "ou_algo_wu", "吴算法", "模型平台", "内部 Qwen2.5-32B 结构化推理集群昨晚扩容到了 4 卡，JSON Schema 并发吞吐提升一倍，各业务方可以直接切流量。", 0, t0 + 15 * 60000),
            ("om_seed_008", "oc_p2p_zhang", None, None, None, "ou_vp_zhang", "张总监", "技术VP", "小林，下午网关压测和华东客户包如果有卡点随时同步我，明早周会要过上线评审。", 0, t0 + 18 * 60000),
            ("om_seed_009", "oc_water_daily", None, None, None, "ou_member_x", "小周", "前端开发", "今天霸王茶姬买一送一，上车的接龙 +1", 1, t0 + 20 * 60000),
            ("om_seed_010", "oc_water_daily", None, None, None, "ou_qa_liu", "刘测试", "测试负责", "+1", 1, t0 + 21 * 60000),
        ]
        for m in seed_msgs:
            self.insert_message_raw(*m, mark_dirty=False)

        # Seed Watched Persons (Module 4)
        self.upsert_watch_person(
            target_open_id="ou_vp_zhang",
            target_name="张总监",
            target_role="技术VP · 直属主管",
            filter_mode="NON_TRIVIAL",
            scoped_chat_ids=[],
        )
        self.upsert_watch_person(
            target_open_id="ou_pm_lin",
            target_name="林产品",
            target_role="华东交付 PM",
            filter_mode="WORK_ONLY",
            scoped_chat_ids=["oc_vip_delivery", "oc_pay_v24"],
        )

        # Seed Watched Tasks (Module 3: 1 Task <-> Multiple Chats!)
        t_pay = self.create_watch_task(
            title="交易网关 V2.4 压测与上线评审",
            keywords=["网关", "V2.4", "压测", "证书", "退款路由", "沙箱"],
            key_person_ids=["ou_chen_dev", "ou_vp_zhang", "ou_ops_zhao"],
            priority=0,
            watch_conditions=[
                "STAGE_COMPLETED",
                "BLOCKER_NEW",
                "BLOCKER_RESOLVED",
                "ETA_CHANGED",
                "DECISION_REQUIRED",
            ],
            chat_ids=["oc_pay_v24", "oc_p2p_zhang"],
            initial_snapshot={
                "current_stage": "核心退款路由已合入，待 14:00 启动全链路压测",
                "active_blockers": [],
                "current_eta": "今日 14:00 启动压测，明早周会评审",
                "pending_decisions": [],
            },
            initial_timeline=[
                {
                    "time_ms": t0 + 1 * 60000,
                    "chat_id": "oc_pay_v24",
                    "chat_name": "交易网关 V2.4 联调群",
                    "change_type": "STAGE_COMPLETED",
                    "summary": "V2.4 退款路由代码合并就绪，监控面板已挂载",
                    "evidence_msg_ids": ["om_seed_001", "om_seed_003"],
                },
                {
                    "time_ms": t0 + 18 * 60000,
                    "chat_id": "oc_p2p_zhang",
                    "chat_name": "张总监 · 技术VP（1v1 单聊）",
                    "change_type": "DECISION_REQUIRED",
                    "summary": "张总监要求明早周会前同步压测与交付卡点",
                    "evidence_msg_ids": ["om_seed_008"],
                },
            ],
        )

        self.create_watch_task(
            title="华东标杆客户私有化包与对账交付",
            keywords=["华东", "私有化", "部署包", "对账", "退款状态码", "交付"],
            key_person_ids=["ou_pm_lin", "ou_fin_sun"],
            priority=1,
            watch_conditions=[
                "STAGE_COMPLETED",
                "BLOCKER_NEW",
                "BLOCKER_RESOLVED",
                "ETA_CHANGED",
                "DECISION_REQUIRED",
            ],
            chat_ids=["oc_vip_delivery", "oc_pay_v24", "oc_p2p_zhang"],
            initial_snapshot={
                "current_stage": "K8s 底座验收通过，待提交最终部署包",
                "active_blockers": [],
                "current_eta": "本周五提交部署包",
                "pending_decisions": ["新版对账导出 CSV 是否兼容旧版逆向退款状态码"],
            },
            initial_timeline=[
                {
                    "time_ms": t0 + 8 * 60000,
                    "chat_id": "oc_vip_delivery",
                    "chat_name": "华东标杆客户私有化交付群",
                    "change_type": "STAGE_COMPLETED",
                    "summary": "私有化环境 K8s 底座验收通过",
                    "evidence_msg_ids": ["om_seed_005"],
                }
            ],
        )

        # Seed Initial Alerts so Inbox immediately shows tangible value
        self.insert_alert(
            source_type="WATCH_PERSON",
            rule_ref_id="ou_vp_zhang",
            task_id=t_pay["task_id"],
            chat_id="oc_p2p_zhang",
            chat_name="张总监 · 技术VP（1v1 单聊）",
            sender_name="张总监",
            priority=0,
            change_type="KEY_PERSON_MSG",
            headline="张总监（1v1 单聊）：下午网关压测和华东客户包若有卡点随时同步，明早周会过上线评审",
            detail_note="命中关注人员「张总监」直通规则",
            evidence_msg_ids=["om_seed_008"],
            src_msg_time_ms=t0 + 18 * 60000,
            delivered_at_ms=t0 + 18 * 60000 + 3200,
        )

        # Seed Initial Live Group Boards (Module 2)
        board_ts = t0 + 22 * 60000
        self._exec(
            """
            INSERT INTO chat_live_boards(chat_id, summary_line, topics_json, open_issues_json, last_patched_at_ms, patch_count)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                "oc_pay_v24",
                "V2.4 核心退款路由已合入主干，压测脚本与 Grafana 监控就绪，计划 14:00 启动压测。",
                json.dumps(
                    [
                        {
                            "topic_id": "tpc_pay_01",
                            "topic_title": "V2.4 退款路由联调与压测准备",
                            "conclusion": "后端代码已合并，测试造数与 8000 QPS Grafana 监控看板挂载完毕，定于 14:00 压测。",
                            "evidence_msg_ids": ["om_seed_001", "om_seed_002", "om_seed_003"],
                            "updated_at_ms": board_ts,
                        }
                    ],
                    ensure_ascii=False,
                ),
                json.dumps(
                    [
                        {
                            "issue_id": "iss_pay_01",
                            "title": "沙箱网关压测入口待正式放通并验证证书有效性",
                            "owner_hint": "陈工 / 赵运维",
                            "status": "OPEN",
                            "resolution_note": "",
                            "evidence_msg_ids": ["om_seed_002"],
                            "created_at_ms": board_ts,
                            "updated_at_ms": board_ts,
                            "linked_task_id": t_pay["task_id"],
                        }
                    ],
                    ensure_ascii=False,
                ),
                board_ts,
                1,
            ),
        )
        self._exec(
            """
            INSERT INTO chat_live_boards(chat_id, summary_line, topics_json, open_issues_json, last_patched_at_ms, patch_count)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                "oc_vip_delivery",
                "客户 K8s 底座已验收通过，财务侧提出对账 CSV 旧状态码兼容疑问待拍板。",
                json.dumps(
                    [
                        {
                            "topic_id": "tpc_vip_01",
                            "topic_title": "华东私有化基础设施交付",
                            "conclusion": "客户侧 K8s 集群底座验收通过，计划周五交付最终部署包。",
                            "evidence_msg_ids": ["om_seed_005"],
                            "updated_at_ms": board_ts,
                        }
                    ],
                    ensure_ascii=False,
                ),
                json.dumps(
                    [
                        {
                            "issue_id": "iss_vip_01",
                            "title": "新版对账导出 CSV 是否兼容旧版逆向退款状态码尚未明确回复客户",
                            "owner_hint": "林产品 / 孙实施",
                            "status": "OPEN",
                            "resolution_note": "",
                            "evidence_msg_ids": ["om_seed_006"],
                            "created_at_ms": board_ts,
                            "updated_at_ms": board_ts,
                            "linked_task_id": None,
                        }
                    ],
                    ensure_ascii=False,
                ),
                board_ts,
                1,
            ),
        )
        self._exec(
            """
            INSERT INTO chat_live_boards(chat_id, summary_line, topics_json, open_issues_json, last_patched_at_ms, patch_count)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                "oc_ai_collab",
                "Qwen2.5-32B 推理集群完成 4 卡扩容，JSON 结构化吞吐翻倍。",
                json.dumps(
                    [
                        {
                            "topic_id": "tpc_ai_01",
                            "topic_title": "内部结构化推理算力扩容",
                            "conclusion": "Qwen2.5-32B 集群已扩容至 4 卡，JSON Schema 吞吐提升 100%，业务可切流。",
                            "evidence_msg_ids": ["om_seed_007"],
                            "updated_at_ms": board_ts,
                        }
                    ],
                    ensure_ascii=False,
                ),
                "[]",
                board_ts,
                1,
            ),
        )
        self._exec(
            """
            INSERT INTO chat_live_boards(chat_id, summary_line, topics_json, open_issues_json, last_patched_at_ms, patch_count)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            ("oc_water_daily", "", "[]", "[]", board_ts, 0),
        )

    # -------------------- Messages & Watermarks --------------------
    def insert_message_raw(
        self,
        message_id: str,
        chat_id: str,
        thread_id: Optional[str],
        root_id: Optional[str],
        parent_id: Optional[str],
        sender_open_id: str,
        sender_name: str,
        sender_role: str,
        clean_text: str,
        is_noise: int,
        create_time_ms: int,
        mark_dirty: bool = True,
        is_mention_me: int = 0,
    ) -> bool:
        """幂等插入消息并原子推进会话水位与脏标记计数。若为新消息返回 True。"""
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT OR IGNORE INTO messages_store(
                    message_id, chat_id, thread_id, root_id, parent_id,
                    sender_open_id, sender_name, sender_role, clean_text, is_noise, is_mention_me, create_time_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    message_id,
                    chat_id,
                    thread_id,
                    root_id,
                    parent_id,
                    sender_open_id,
                    sender_name,
                    sender_role,
                    clean_text,
                    int(bool(is_noise)),
                    int(bool(is_mention_me)),
                    create_time_ms,
                ),
            )
            if cur.rowcount == 0:
                if is_mention_me:
                    self._conn.execute(
                        "UPDATE messages_store SET is_mention_me = 1 WHERE message_id = ? AND is_mention_me = 0",
                        (message_id,),
                    )
                    self._conn.commit()
                return False

            if mark_dirty and not is_noise:
                self._conn.execute(
                    """
                    UPDATE monitored_chats
                    SET last_message_id = ?,
                        last_msg_create_time_ms = MAX(last_msg_create_time_ms, ?),
                        dirty_msg_count = dirty_msg_count + 1,
                        last_valid_msg_at_ms = MAX(last_valid_msg_at_ms, ?)
                    WHERE chat_id = ?
                    """,
                    (message_id, create_time_ms, create_time_ms, chat_id),
                )
            else:
                self._conn.execute(
                    """
                    UPDATE monitored_chats
                    SET last_message_id = ?,
                        last_msg_create_time_ms = MAX(last_msg_create_time_ms, ?)
                    WHERE chat_id = ?
                    """,
                    (message_id, create_time_ms, chat_id),
                )
            self._conn.commit()
            return True

    def list_chats(self) -> List[Dict[str, Any]]:
        rows = self._query(
            """
            SELECT c.*,
                   (SELECT COUNT(*) FROM messages_store m WHERE m.chat_id = c.chat_id) AS total_messages
            FROM monitored_chats c
            ORDER BY c.chat_mode ASC, c.last_msg_create_time_ms DESC
            """
        )
        for r in rows:
            r["applink_url"] = f"https://applink.feishu.cn/client/chat/open?openChatId={r['chat_id']}"
        return rows

    def get_chat(self, chat_id: str) -> Optional[Dict[str, Any]]:
        row = self._query_one("SELECT * FROM monitored_chats WHERE chat_id = ?", (chat_id,))
        if row:
            row["applink_url"] = f"https://applink.feishu.cn/client/chat/open?openChatId={chat_id}"
        return row

    def update_chat_settings(self, chat_id: str, patch: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        fields, vals = [], []
        for col in ("enable_event_track", "enable_digest_track", "snooze_until_ms", "chat_name"):
            if col in patch:
                fields.append(f"{col} = ?")
                vals.append(int(patch[col]) if col != "chat_name" else str(patch[col]))
        if fields:
            vals.append(chat_id)
            self._exec(f"UPDATE monitored_chats SET {', '.join(fields)} WHERE chat_id = ?", tuple(vals))
        return self.get_chat(chat_id)

    def upsert_monitored_chat(
        self,
        chat_id: str,
        chat_mode: str,
        chat_name: str,
        avatar_tag: str = "群",
        member_count: int = 2,
    ) -> None:
        self._exec(
            """
            INSERT INTO monitored_chats(chat_id, chat_mode, chat_name, avatar_tag, member_count, enable_event_track, enable_digest_track)
            VALUES (?, ?, ?, ?, ?, 1, ?)
            ON CONFLICT(chat_id) DO UPDATE SET
                chat_name = excluded.chat_name,
                chat_mode = excluded.chat_mode
            """,
            (chat_id, chat_mode, chat_name, avatar_tag, member_count, 1 if chat_mode != "p2p" else 0),
        )

    def get_message_context(self, chat_id: str, evidence_ids: List[str], window: int = 8) -> Dict[str, Any]:
        all_msgs = self._query(
            "SELECT * FROM messages_store WHERE chat_id = ? ORDER BY create_time_ms ASC",
            (chat_id,),
        )
        chat = self.get_chat(chat_id)
        if not all_msgs:
            return {"chat": chat, "messages": [], "evidence_ids": evidence_ids}

        ev_set = set(evidence_ids or [])
        hit_indices = [i for i, m in enumerate(all_msgs) if m["message_id"] in ev_set]
        if hit_indices:
            lo = max(0, min(hit_indices) - window)
            hi = min(len(all_msgs), max(hit_indices) + window + 1)
            sliced = all_msgs[lo:hi]
        else:
            sliced = all_msgs[-min(len(all_msgs), window * 2) :]

        msg_by_id = {m["message_id"]: m for m in all_msgs}
        for m in sliced:
            m["is_evidence"] = m["message_id"] in ev_set
            if m.get("parent_id") and m["parent_id"] in msg_by_id:
                pm = msg_by_id[m["parent_id"]]
                m["reply_preview"] = f"{pm['sender_name']}: {pm['clean_text'][:48]}"
            else:
                m["reply_preview"] = None
        return {"chat": chat, "messages": sliced, "evidence_ids": list(ev_set)}

    def get_recent_messages(self, chat_id: str, since_ms: int = 0, limit: int = 60) -> List[Dict[str, Any]]:
        return self._query(
            """
            SELECT * FROM messages_store
            WHERE chat_id = ? AND create_time_ms > ?
            ORDER BY create_time_ms ASC
            LIMIT ?
            """,
            (chat_id, since_ms, limit),
        )

    # -------------------- Tasks & Persons --------------------
    def list_watch_tasks(self) -> List[Dict[str, Any]]:
        rows = self._query("SELECT * FROM watch_tasks ORDER BY priority ASC, updated_at_ms DESC")
        bindings = self._query("SELECT task_id, chat_id FROM task_chat_bindings")
        chats_map = {c["chat_id"]: c["chat_name"] for c in self.list_chats()}
        bmap: Dict[str, List[Dict[str, str]]] = {}
        for b in bindings:
            bmap.setdefault(b["task_id"], []).append(
                {"chat_id": b["chat_id"], "chat_name": chats_map.get(b["chat_id"], b["chat_id"])}
            )
        out = []
        for r in rows:
            r["keywords"] = json.loads(r.pop("keywords_json") or "[]")
            r["key_person_ids"] = json.loads(r.pop("key_person_ids_json") or "[]")
            r["watch_conditions"] = json.loads(r.pop("watch_conditions_json") or "[]")
            r["state_snapshot"] = json.loads(r.pop("state_snapshot_json") or "{}")
            r["timeline"] = json.loads(r.pop("timeline_json") or "[]")
            r["bound_chats"] = bmap.get(r["task_id"], [])
            r["chat_ids"] = [x["chat_id"] for x in r["bound_chats"]]
            out.append(r)
        return out

    def get_tasks_for_chat(self, chat_id: str) -> List[Dict[str, Any]]:
        now = now_ms()
        return [
            t
            for t in self.list_watch_tasks()
            if t["status"] == "ACTIVE"
            and t.get("snooze_until_ms", 0) <= now
            and chat_id in t["chat_ids"]
        ]

    def create_watch_task(
        self,
        title: str,
        keywords: List[str],
        key_person_ids: List[str],
        priority: int,
        watch_conditions: List[str],
        chat_ids: List[str],
        initial_snapshot: Optional[Dict[str, Any]] = None,
        initial_timeline: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        task_id = f"tsk_{uuid.uuid4().hex[:10]}"
        ts = now_ms()
        snap = initial_snapshot or {
            "current_stage": "新建监控中，等待关联会话最新动态",
            "active_blockers": [],
            "current_eta": "待定",
            "pending_decisions": [],
        }
        tl = initial_timeline or []
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO watch_tasks(
                    task_id, title, keywords_json, key_person_ids_json, priority,
                    watch_conditions_json, state_snapshot_json, timeline_json, status, updated_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'ACTIVE', ?)
                """,
                (
                    task_id,
                    title,
                    json.dumps(keywords, ensure_ascii=False),
                    json.dumps(key_person_ids, ensure_ascii=False),
                    int(priority),
                    json.dumps(watch_conditions, ensure_ascii=False),
                    json.dumps(snap, ensure_ascii=False),
                    json.dumps(tl, ensure_ascii=False),
                    ts,
                ),
            )
            for cid in set(chat_ids):
                self._conn.execute(
                    "INSERT OR IGNORE INTO task_chat_bindings(task_id, chat_id) VALUES (?, ?)",
                    (task_id, cid),
                )
            self._conn.commit()
        return [t for t in self.list_watch_tasks() if t["task_id"] == task_id][0]

    def update_task_state_and_timeline(
        self,
        task_id: str,
        new_snapshot: Dict[str, Any],
        timeline_entry: Dict[str, Any],
    ) -> None:
        tasks = [t for t in self.list_watch_tasks() if t["task_id"] == task_id]
        if not tasks:
            return
        t = tasks[0]
        tl = t["timeline"]
        tl.insert(0, timeline_entry)
        tl = tl[:30]
        self._exec(
            """
            UPDATE watch_tasks
            SET state_snapshot_json = ?, timeline_json = ?, updated_at_ms = ?
            WHERE task_id = ?
            """,
            (
                json.dumps(new_snapshot, ensure_ascii=False),
                json.dumps(tl, ensure_ascii=False),
                now_ms(),
                task_id,
            ),
        )

    def delete_watch_task(self, task_id: str) -> None:
        self._exec("DELETE FROM watch_tasks WHERE task_id = ?", (task_id,))

    def snooze_task(self, task_id: str, duration_ms: int) -> None:
        self._exec(
            "UPDATE watch_tasks SET snooze_until_ms = ? WHERE task_id = ?",
            (now_ms() + duration_ms, task_id),
        )

    def list_watch_persons(self) -> List[Dict[str, Any]]:
        rows = self._query("SELECT * FROM watch_persons ORDER BY created_at_ms ASC")
        for r in rows:
            r["scoped_chat_ids"] = json.loads(r.pop("scoped_chat_ids_json") or "[]")
        return rows

    def upsert_watch_person(
        self,
        target_open_id: str,
        target_name: str,
        target_role: str = "",
        filter_mode: str = "NON_TRIVIAL",
        scoped_chat_ids: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        pid = f"prs_{uuid.uuid4().hex[:8]}"
        ts = now_ms()
        self._exec(
            """
            INSERT INTO watch_persons(
                person_rule_id, target_open_id, target_name, target_role,
                filter_mode, scoped_chat_ids_json, created_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(target_open_id) DO UPDATE SET
                target_name = excluded.target_name,
                target_role = excluded.target_role,
                filter_mode = excluded.filter_mode,
                scoped_chat_ids_json = excluded.scoped_chat_ids_json
            """,
            (
                pid,
                target_open_id,
                target_name,
                target_role,
                filter_mode,
                json.dumps(scoped_chat_ids or [], ensure_ascii=False),
                ts,
            ),
        )
        return [p for p in self.list_watch_persons() if p["target_open_id"] == target_open_id][0]

    def delete_watch_person(self, person_rule_id: str) -> None:
        self._exec("DELETE FROM watch_persons WHERE person_rule_id = ?", (person_rule_id,))

    def snooze_person(self, target_open_id: str, duration_ms: int) -> None:
        self._exec(
            "UPDATE watch_persons SET snooze_until_ms = ? WHERE target_open_id = ?",
            (now_ms() + duration_ms, target_open_id),
        )

    # -------------------- Alerts & Feedbacks --------------------
    def insert_alert(
        self,
        source_type: str,
        rule_ref_id: str,
        task_id: Optional[str],
        chat_id: str,
        chat_name: str,
        sender_name: str,
        priority: int,
        change_type: str,
        headline: str,
        detail_note: str,
        evidence_msg_ids: List[str],
        src_msg_time_ms: int,
        delivered_at_ms: Optional[int] = None,
    ) -> Dict[str, Any]:
        aid = f"alt_{uuid.uuid4().hex[:10]}"
        deliv = delivered_at_ms or now_ms()
        latency = max(120, deliv - src_msg_time_ms)
        self._exec(
            """
            INSERT INTO event_alerts(
                alert_id, source_type, rule_ref_id, task_id, chat_id, chat_name,
                sender_name, priority, change_type, headline, detail_note,
                evidence_msg_ids_json, src_msg_time_ms, delivered_at_ms, delivery_latency_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                aid,
                source_type,
                rule_ref_id,
                task_id,
                chat_id,
                chat_name,
                sender_name,
                int(priority),
                change_type,
                headline,
                detail_note,
                json.dumps(evidence_msg_ids, ensure_ascii=False),
                src_msg_time_ms,
                deliv,
                latency,
            ),
        )
        return self.get_alert(aid)  # type: ignore

    def merge_alert_in_place(
        self,
        alert_id: str,
        appended_text: str,
        new_msg_id: str,
    ) -> Optional[Dict[str, Any]]:
        alert = self.get_alert(alert_id)
        if not alert:
            return None
        ev_ids = alert["evidence_msg_ids"]
        if new_msg_id not in ev_ids:
            ev_ids.append(new_msg_id)
        merged_cnt = alert["merged_count"] + 1
        new_headline = f"{alert['headline']} ｜ 追发：{appended_text}"
        self._exec(
            """
            UPDATE event_alerts
            SET headline = ?,
                detail_note = ?,
                evidence_msg_ids_json = ?,
                merged_count = ?,
                delivered_at_ms = ?,
                feedback_state = CASE WHEN chat_id IN (
                    SELECT chat_id FROM monitored_chats WHERE chat_mode = 'p2p'
                ) THEN 'UNREAD' ELSE feedback_state END
            WHERE alert_id = ?
            """,
            (
                new_headline[:260],
                f"15 秒防连响原地合并（已聚合 {merged_cnt} 条连续发言）",
                json.dumps(ev_ids, ensure_ascii=False),
                merged_cnt,
                now_ms(),
                alert_id,
            ),
        )
        return self.get_alert(alert_id)

    def get_alert(self, alert_id: str) -> Optional[Dict[str, Any]]:
        r = self._query_one("SELECT * FROM event_alerts WHERE alert_id = ?", (alert_id,))
        if not r:
            return None
        r["evidence_msg_ids"] = json.loads(r.pop("evidence_msg_ids_json") or "[]")
        r["applink_url"] = f"https://applink.feishu.cn/client/chat/open?openChatId={r['chat_id']}"
        return r

    def list_alerts(self) -> List[Dict[str, Any]]:
        rows = self._query(
            "SELECT * FROM event_alerts ORDER BY CASE WHEN feedback_state='UNREAD' THEN 0 ELSE 1 END ASC, priority ASC, delivered_at_ms DESC LIMIT 100"
        )
        for r in rows:
            r["evidence_msg_ids"] = json.loads(r.pop("evidence_msg_ids_json") or "[]")
            r["applink_url"] = f"https://applink.feishu.cn/client/chat/open?openChatId={r['chat_id']}"
        return rows

    def build_inbox_cards(self, alerts: List[Dict[str, Any]], chats: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        chat_names = {c["chat_id"]: c["chat_name"] for c in chats if c["chat_mode"] == "p2p"}
        groups: Dict[str, List[Dict[str, Any]]] = {}
        cards = []
        for alert in alerts:
            chat_id = alert["chat_id"]
            if chat_id in chat_names:
                if chat_id not in groups:
                    groups[chat_id] = []
                    cards.append({"_private_chat_id": chat_id})
                groups[chat_id].append(alert)
            else:
                cards.append(alert)

        for index, card in enumerate(cards):
            chat_id = card.get("_private_chat_id")
            if not chat_id:
                continue
            members = groups[chat_id]
            unread = [a for a in members if a["feedback_state"] == "UNREAD"]
            visible = unread or [a for a in members if a["feedback_state"] == "KNOWN"] or members
            recent = sorted(visible, key=lambda a: a["delivered_at_ms"], reverse=True)
            evidence = list(dict.fromkeys(mid for a in recent for mid in reversed(a["evidence_msg_ids"])))
            shown_evidence = evidence[:60]
            messages = self._query(
                f"SELECT clean_text, create_time_ms FROM messages_store WHERE chat_id = ? "
                f"AND message_id IN ({','.join('?' for _ in shown_evidence)})",
                (chat_id, *shown_evidence),
            ) if shown_evidence else []
            points = summarize_private_reminders(messages) or [recent[0]["headline"]]
            cards[index] = {
                **recent[0],
                "chat_name": chat_names[chat_id],
                "source_type": "DIRECT_P2P",
                "summary_points": points,
                "message_count": len(evidence),
                "src_msg_time_ms": recent[0]["delivered_at_ms"],
                "evidence_msg_ids": shown_evidence,
                "alert_versions": [
                    {"alert_id": a["alert_id"], "merged_count": a["merged_count"]} for a in unread
                ],
            }
        return cards

    def apply_alert_feedback(
        self,
        alert_id: str,
        action: str,
        snooze_minutes: int = 120,
        expected_merged_count: Optional[int] = None,
    ) -> Optional[Dict[str, Any]]:
        alert = self.get_alert(alert_id)
        if not alert:
            return None
        if expected_merged_count is not None and (
            alert["merged_count"] != expected_merged_count or alert["feedback_state"] != "UNREAD"
        ):
            return None
        ts = now_ms()
        state_map = {
            "KNOWN": "KNOWN",
            "IRRELEVANT": "IRRELEVANT",
            "SNOOZE": "SNOOZED",
        }
        new_state = state_map.get(action, "KNOWN")
        self._exec(
            "UPDATE event_alerts SET feedback_state = ?, feedback_at_ms = ? WHERE alert_id = ?",
            (new_state, ts, alert_id),
        )

        if action == "IRRELEVANT":
            # Extract negative terms & save negative sample to suppress similar future triggers
            msgs = self._query(
                f"SELECT clean_text FROM messages_store WHERE message_id IN ({','.join(['?']*len(alert['evidence_msg_ids']))})"
                if alert["evidence_msg_ids"]
                else "SELECT '' AS clean_text WHERE 0",
                tuple(alert["evidence_msg_ids"]),
            )
            raw_snippet = " | ".join(m["clean_text"] for m in msgs) or alert["headline"]
            terms = [w for w in raw_snippet.replace("，", " ").replace("。", " ").split() if len(w) >= 2][:6]
            self._exec(
                """
                INSERT INTO task_negative_feedbacks(
                    task_id, rule_ref_id, alert_headline, raw_snippet, suppressed_terms_json, created_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    alert.get("task_id"),
                    alert["rule_ref_id"],
                    alert["headline"],
                    raw_snippet,
                    json.dumps(terms, ensure_ascii=False),
                    ts,
                ),
            )
        elif action == "SNOOZE":
            dur_ms = snooze_minutes * 60 * 1000
            if alert["source_type"] == "WATCH_TASK" and alert.get("task_id"):
                self.snooze_task(alert["task_id"], dur_ms)
            elif alert["source_type"] == "WATCH_PERSON":
                self.snooze_person(alert["rule_ref_id"], dur_ms)

        return self.get_alert(alert_id)

    def get_negative_feedbacks(self, task_id: Optional[str], rule_ref_id: Optional[str]) -> List[Dict[str, Any]]:
        rows = self._query(
            """
            SELECT * FROM task_negative_feedbacks
            WHERE (task_id IS NOT NULL AND task_id = ?) OR (rule_ref_id IS NOT NULL AND rule_ref_id = ?)
            ORDER BY created_at_ms DESC LIMIT 8
            """,
            (task_id or "", rule_ref_id or ""),
        )
        for r in rows:
            r["suppressed_terms"] = json.loads(r.pop("suppressed_terms_json") or "[]")
        return rows

    # -------------------- Live Group Boards (24h Window & Max 3 Items) --------------------
    def _prune_board_24h_and_cap3(
        self,
        chat_id: str,
        summary_line: str,
        topics: List[Dict[str, Any]],
        issues: List[Dict[str, Any]],
    ) -> tuple[str, List[Dict[str, Any]], List[Dict[str, Any]], int]:
        """排除 24 小时前的陈旧事项，并强制每个群聊最多保留 3 个重点事项。"""
        cutoff_24h = now_ms() - 24 * 3600 * 1000
        msg_rows = self._query(
            "SELECT message_id, create_time_ms, is_noise FROM messages_store WHERE chat_id = ?",
            (chat_id,),
        )
        msg_time_map = {r["message_id"]: int(r["create_time_ms"]) for r in msg_rows}
        has_recent_valid_msg = any(
            int(r["create_time_ms"]) >= cutoff_24h and not r["is_noise"] for r in msg_rows
        )
        if msg_rows and not has_recent_valid_msg:
            return "", [], [], 0

        def _item_latest_ts(item: Dict[str, Any]) -> int:
            ev_ids = item.get("evidence_msg_ids") or []
            known_ts = [msg_time_map[mid] for mid in ev_ids if mid in msg_time_map]
            if known_ts:
                return max(known_ts)
            return int(item.get("updated_at_ms") or item.get("created_at_ms") or 0)

        fresh_issues = [i for i in issues if _item_latest_ts(i) >= cutoff_24h]
        fresh_topics = [t for t in topics if _item_latest_ts(t) >= cutoff_24h]

        fresh_issues.sort(key=_item_latest_ts, reverse=True)
        fresh_topics.sort(key=_item_latest_ts, reverse=True)

        # 同一条公告可能跨刷新被反复改写为近似标题。合并后再占用展示名额。
        unique_topics = []
        for topic in fresh_topics:
            title = "".join(c for c in topic["topic_title"] if c.isalnum()).lower()
            evidence = topic.get("evidence_msg_ids") or []
            for kept, kept_title in unique_topics:
                kept_evidence = kept.get("evidence_msg_ids") or []
                if set(evidence).intersection(kept_evidence) and (
                    title and SequenceMatcher(None, title, kept_title, autojunk=False).ratio() >= 0.72
                ):
                    kept["evidence_msg_ids"] = list(dict.fromkeys(kept_evidence + evidence))
                    kept["updated_at_ms"] = max(kept.get("updated_at_ms", 0), topic.get("updated_at_ms", 0))
                    if not kept.get("conclusion"):
                        kept["conclusion"] = topic.get("conclusion", "")
                    break
            else:
                unique_topics.append((topic, title))

        open_iss = [i for i in fresh_issues if i.get("status") == "OPEN"][:3]
        resolved_iss = [i for i in fresh_issues if i.get("status") != "OPEN"][:2]
        remaining_slots = max(0, 3 - len(open_iss))
        capped_topics = [topic for topic, _ in unique_topics[:remaining_slots]]
        capped_issues = open_iss + resolved_iss

        if not open_iss and not capped_topics:
            summary_line = ""
        latest_evidence_ms = max((_item_latest_ts(item) for item in capped_topics + open_iss), default=0)
        return summary_line, capped_topics, capped_issues, latest_evidence_ms

    def resolve_self_open_id(self) -> str:
        row = self._query_one("SELECT value_json FROM system_config WHERE key = 'self_open_id'")
        if row and row.get("value_json"):
            try:
                val = str(json.loads(row["value_json"])).strip()
                if val:
                    return val
            except Exception:
                pass
        base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        sdir = os.path.join(base_dir, "data", "lark_spool")
        me_path = os.path.join(sdir, "_me.json")
        if os.path.isfile(me_path):
            try:
                with open(me_path, "r", encoding="utf-8") as f:
                    me_raw = json.load(f)
                me_data = me_raw.get("data") if isinstance(me_raw.get("data"), dict) else me_raw
                u_blk = ((me_data.get("identities") or {}).get("user") if isinstance(me_data, dict) else None) or me_data
                if isinstance(u_blk, dict):
                    oid = str(u_blk.get("openId") or u_blk.get("open_id") or u_blk.get("user_id") or "").strip()
                    if oid:
                        return oid
            except Exception:
                pass
        chats_path = os.path.join(sdir, "_chats.json")
        if os.path.isfile(chats_path):
            try:
                with open(chats_path, "r", encoding="utf-8") as f:
                    raw = json.load(f)
                items = ((raw.get("data") or raw).get("chats")) or []
                votes: Dict[str, int] = {}
                for c in items:
                    if c.get("chat_mode") == "p2p" and c.get("p2p_target_type") == "user":
                        tid = c.get("p2p_target_id") or ""
                        oid = c.get("owner_id") or ""
                        if oid and tid and oid != tid:
                            votes[oid] = votes.get(oid, 0) + 1
                if votes:
                    return max(votes.items(), key=lambda kv: kv[1])[0]
            except Exception:
                pass
        return ""

    def list_live_boards(self) -> List[Dict[str, Any]]:
        chats = [c for c in self.list_chats() if c["enable_digest_track"]]
        boards_raw = {
            b["chat_id"]: b for b in self._query("SELECT * FROM chat_live_boards")
        }
        self_oid = self.resolve_self_open_id()
        stats_rows = self._query(
            """
            SELECT chat_id,
                   SUM(CASE WHEN is_mention_me = 1 AND (? = '' OR sender_open_id != ?) THEN 1 ELSE 0 END) AS mention_cnt,
                   SUM(CASE WHEN ? != '' AND sender_open_id = ? THEN 1 ELSE 0 END) AS speak_cnt
            FROM messages_store
            GROUP BY chat_id
            """,
            (self_oid, self_oid, self_oid, self_oid),
        )
        stats_map = {
            r["chat_id"]: (int(r["mention_cnt"] or 0), int(r["speak_cnt"] or 0))
            for r in stats_rows
        }

        now = now_ms()
        fresh_cutoff = now - 15 * 60 * 1000
        result = []
        for c in chats:
            cid = c["chat_id"]
            b = boards_raw.get(cid)
            raw_topics = json.loads(b["topics_json"]) if b else []
            raw_issues = json.loads(b["open_issues_json"]) if b else []
            raw_summary = b["summary_line"] if b else ""
            summary_line, topics, issues, latest_evidence_ms = self._prune_board_24h_and_cap3(
                cid, raw_summary, raw_topics, raw_issues
            )

            for t in topics:
                t["just_updated"] = t.get("updated_at_ms", 0) >= fresh_cutoff and (b["patch_count"] > 1 if b else False)
            for iss in issues:
                iss["just_updated"] = iss.get("updated_at_ms", 0) >= fresh_cutoff and (b["patch_count"] > 1 if b else False)
            open_cnt = sum(1 for i in issues if i.get("status") == "OPEN")
            is_substantive = bool(topics or open_cnt > 0)
            mention_cnt, speak_cnt = stats_map.get(cid, (0, 0))
            engagement_score = mention_cnt * 3 + speak_cnt * 2
            result.append(
                {
                    "chat_id": cid,
                    "chat_name": c["chat_name"],
                    "chat_mode": c["chat_mode"],
                    "avatar_tag": c["avatar_tag"],
                    "member_count": c["member_count"],
                    "dirty_msg_count": c["dirty_msg_count"],
                    "last_valid_msg_at_ms": c["last_valid_msg_at_ms"],
                    "board_synced_at_ms": c["board_synced_at_ms"],
                    "applink_url": c["applink_url"],
                    "summary_line": summary_line,
                    "topics": topics,
                    "open_issues": issues,
                    "open_issue_count": open_cnt,
                    "is_substantive": is_substantive,
                    "read_cursor_ms": latest_evidence_ms,
                    "is_unread": latest_evidence_ms > c["board_read_through_ms"],
                    "mention_me_count": mention_cnt,
                    "my_speak_count": speak_cnt,
                    "engagement_score": engagement_score,
                    "last_patched_at_ms": b["last_patched_at_ms"] if b else 0,
                    "patch_count": b["patch_count"] if b else 0,
                }
            )
        result.sort(
            key=lambda x: (
                not x["is_unread"],
                0 if (x["is_substantive"] or x["dirty_msg_count"] > 0) else 1,
                -x["engagement_score"],
                -x["mention_me_count"],
                -x["my_speak_count"],
                -x["open_issue_count"],
                -x["last_patched_at_ms"],
            )
        )
        return result

    def set_board_read_through(self, cursors: Dict[str, int]) -> None:
        with self._lock, self._conn:
            self._conn.executemany(
                """
                UPDATE monitored_chats
                SET board_read_through_ms = CASE WHEN ? = 0 THEN 0 ELSE MAX(board_read_through_ms, ?) END
                WHERE chat_id = ?
                """,
                [(through_ms, through_ms, chat_id) for chat_id, through_ms in cursors.items()],
            )

    def apply_board_json_patch(
        self,
        chat_id: str,
        summary_line: Optional[str],
        patches: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        ts = now_ms()
        existing = self._query_one("SELECT * FROM chat_live_boards WHERE chat_id = ?", (chat_id,))
        topics: List[Dict[str, Any]] = json.loads(existing["topics_json"]) if existing else []
        issues: List[Dict[str, Any]] = json.loads(existing["open_issues_json"]) if existing else []
        cur_summary = existing["summary_line"] if existing else ""
        patch_count = (existing["patch_count"] if existing else 0) + (1 if patches else 0)

        # 若模型对近 24h 全量消息做了去重重算（_replace_all），保留已有 linked_task_id 映射后整板干净替换，彻底杜绝重复条目堆积
        if patches and any(p.get("_replace_all") for p in patches):
            old_links = {
                i["title"][:8]: i.get("linked_task_id")
                for i in issues
                if i.get("linked_task_id")
            }
            topics = []
            issues = []
            cur_summary = ""
            for p in patches:
                op = p.get("op")
                ev_ids = p.get("evidence_msg_ids") or []
                if op == "ADD_OPEN_ISSUE":
                    t_str = (p.get("title") or "").strip()
                    if t_str:
                        issues.append(
                            {
                                "issue_id": f"iss_{uuid.uuid4().hex[:6]}",
                                "title": t_str,
                                "conclusion": (p.get("conclusion") or "").strip(),
                                "owner_hint": p.get("owner_hint", ""),
                                "status": "OPEN",
                                "resolution_note": "",
                                "evidence_msg_ids": ev_ids,
                                "created_at_ms": ts,
                                "updated_at_ms": ts,
                                "linked_task_id": old_links.get(t_str[:8]),
                            }
                        )
                elif op in ("ADD_TOPIC", "UPDATE_CONCLUSION"):
                    tt = (p.get("topic_title") or "").strip()
                    if tt:
                        topics.append(
                            {
                                "topic_id": f"tpc_{uuid.uuid4().hex[:6]}",
                                "topic_title": tt,
                                "conclusion": (p.get("conclusion") or "").strip(),
                                "evidence_msg_ids": ev_ids,
                                "updated_at_ms": ts,
                            }
                        )
        else:
            for p in patches:
                op = p.get("op")
                ev_ids = p.get("evidence_msg_ids") or []
                if op == "ADD_TOPIC":
                    topics.insert(
                        0,
                        {
                            "topic_id": f"tpc_{uuid.uuid4().hex[:6]}",
                            "topic_title": p.get("topic_title", "新增讨论议题"),
                            "conclusion": p.get("conclusion", ""),
                            "evidence_msg_ids": ev_ids,
                            "updated_at_ms": ts,
                        },
                    )
                elif op == "UPDATE_CONCLUSION":
                    target_id = p.get("topic_id")
                    matched = False
                    for t in topics:
                        if t["topic_id"] == target_id or (
                            p.get("topic_title") and p["topic_title"] in t["topic_title"]
                        ):
                            t["conclusion"] = p.get("conclusion", t["conclusion"])
                            for mid in ev_ids:
                                if mid not in t["evidence_msg_ids"]:
                                    t["evidence_msg_ids"].append(mid)
                            t["updated_at_ms"] = ts
                            matched = True
                            break
                    if not matched:
                        topics.insert(
                            0,
                            {
                                "topic_id": f"tpc_{uuid.uuid4().hex[:6]}",
                                "topic_title": p.get("topic_title", "最新议题结论"),
                                "conclusion": p.get("conclusion", ""),
                                "evidence_msg_ids": ev_ids,
                                "updated_at_ms": ts,
                            },
                        )
                elif op == "ADD_OPEN_ISSUE":
                    title = p.get("title", "")
                    if title and not any(title[:12] in i["title"] and i["status"] == "OPEN" for i in issues):
                        issues.insert(
                            0,
                            {
                                "issue_id": f"iss_{uuid.uuid4().hex[:6]}",
                                "title": title,
                                "conclusion": (p.get("conclusion") or "").strip(),
                                "owner_hint": p.get("owner_hint", "待认领"),
                                "status": "OPEN",
                                "resolution_note": "",
                                "evidence_msg_ids": ev_ids,
                                "created_at_ms": ts,
                                "updated_at_ms": ts,
                                "linked_task_id": None,
                            },
                        )
                elif op == "RESOLVE_OPEN_ISSUE":
                    target_iss = p.get("issue_id")
                    kw = p.get("keyword", "")
                    for i in issues:
                        if i["status"] == "OPEN" and (
                            i["issue_id"] == target_iss
                            or (kw and kw in i["title"])
                            or not target_iss
                        ):
                            i["status"] = "RESOLVED"
                            i["resolution_note"] = p.get("resolution_note", "群内最新回复已确认闭环")
                            for mid in ev_ids:
                                if mid not in i["evidence_msg_ids"]:
                                    i["evidence_msg_ids"].append(mid)
                            i["updated_at_ms"] = ts
                            break

        if summary_line is not None:
            cur_summary = summary_line

        cur_summary, topics, issues, _ = self._prune_board_24h_and_cap3(
            chat_id, cur_summary, topics, issues
        )

        with self._lock:
            self._conn.execute(
                """
                INSERT INTO chat_live_boards(chat_id, summary_line, topics_json, open_issues_json, last_patched_at_ms, patch_count)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(chat_id) DO UPDATE SET
                    summary_line = excluded.summary_line,
                    topics_json = excluded.topics_json,
                    open_issues_json = excluded.open_issues_json,
                    last_patched_at_ms = excluded.last_patched_at_ms,
                    patch_count = excluded.patch_count
                """,
                (
                    chat_id,
                    cur_summary,
                    json.dumps(topics, ensure_ascii=False),
                    json.dumps(issues, ensure_ascii=False),
                    ts if patches else (existing["last_patched_at_ms"] if existing else ts),
                    patch_count,
                ),
            )
            self._conn.execute(
                "UPDATE monitored_chats SET dirty_msg_count = 0, board_synced_at_ms = ? WHERE chat_id = ?",
                (ts, chat_id),
            )
            self._conn.commit()
        return [b for b in self.list_live_boards() if b["chat_id"] == chat_id][0]

    def link_issue_to_task(self, chat_id: str, issue_id: str, task_id: str) -> None:
        existing = self._query_one("SELECT * FROM chat_live_boards WHERE chat_id = ?", (chat_id,))
        if not existing:
            return
        issues = json.loads(existing["open_issues_json"])
        for i in issues:
            if i["issue_id"] == issue_id:
                i["linked_task_id"] = task_id
                i["updated_at_ms"] = now_ms()
        self._exec(
            "UPDATE chat_live_boards SET open_issues_json = ? WHERE chat_id = ?",
            (json.dumps(issues, ensure_ascii=False), chat_id),
        )

    # -------------------- Telemetry & SLA Metrics --------------------
    def get_dashboard_metrics(self) -> Dict[str, Any]:
        chats_cnt = self._query_one("SELECT COUNT(*) AS c FROM monitored_chats WHERE enable_event_track=1 OR enable_digest_track=1")["c"]
        msgs_row = self._query_one(
            "SELECT COUNT(*) AS total, SUM(CASE WHEN is_noise=1 THEN 1 ELSE 0 END) AS noise FROM messages_store"
        )
        total_msgs = msgs_row["total"] or 0
        noise_msgs = msgs_row["noise"] or 0

        alerts = self.list_alerts()
        unread_alerts = sum(1 for a in alerts if a["feedback_state"] == "UNREAD")
        interacted = [a for a in alerts if a["feedback_state"] in ("KNOWN", "IRRELEVANT", "SNOOZED")]
        irrelevant = sum(1 for a in interacted if a["feedback_state"] == "IRRELEVANT")
        precision_pct = (
            round((1.0 - irrelevant / len(interacted)) * 100, 1) if interacted else 100.0
        )

        latencies = sorted(a["delivery_latency_ms"] for a in alerts) if alerts else [3200]
        p95_idx = min(len(latencies) - 1, int(len(latencies) * 0.95))
        p95_sec = round(latencies[p95_idx] / 1000.0, 1)
        within_10min_pct = (
            round(sum(1 for x in latencies if x <= 600_000) / len(latencies) * 100, 1)
            if latencies
            else 100.0
        )

        boards = self.list_live_boards()
        total_conclusions = sum(len(b["topics"]) for b in boards)
        total_open_issues = sum(b["open_issue_count"] for b in boards)
        # Estimated saved minutes: ~0.25 min per filtered/summarized message + 1.5 min per cross-chat alert synthesized
        est_saved_min = max(6, round(total_msgs * 0.35 + len(alerts) * 1.8))

        return {
            "monitored_chats_count": chats_cnt,
            "total_messages_scanned": total_msgs,
            "noise_filtered_count": noise_msgs,
            "total_alerts_count": len(alerts),
            "unread_alerts_count": unread_alerts,
            "total_conclusions_count": total_conclusions,
            "open_issues_count": total_open_issues,
            "precision_pct": precision_pct,
            "p95_delivery_sec": p95_sec,
            "within_10min_sla_pct": within_10min_pct,
            "estimated_saved_minutes": est_saved_min,
        }
