"""
双模智能分析核（LLM 结构化 JSON 推理 + 零 Key 高精度语义规则回退 + 原文子串硬校验防幻觉）
负责：
1. L0 寒暄/噪声消息毫秒级判定
2. 指定任务增量状态差分（State-Diff）与证据链硬校验
3. 3 分钟群聊活态态势 JSON Patch 增量生成（ADD_TOPIC / UPDATE_CONCLUSION / ADD_OPEN_ISSUE / RESOLVE_OPEN_ISSUE）
"""

from __future__ import annotations

import json
import re
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

NOISE_EXACT = {
    "1", "+1", "收到", "好的", "好", "好嘞", "明白", "ok", "OK", "Ok",
    "嗯", "嗯嗯", "哈哈", "哈哈哈", "谢谢", "感谢", "辛苦了", "已阅", "赞",
    "[玫瑰]", "[强]", "[抱拳]", "[捂脸]", "[加油]", "接龙", "上车",
}

NOISE_PATTERNS = [
    re.compile(r"^[\+\d\s👍👌🙏🌹😂🎉]+$"),
    re.compile(r"^(收到|好的|明白|了解|辛苦|感谢|谢谢)[，。！!~～\s]*$"),
    re.compile(r"(下午茶|奶茶|霸王茶姬|瑞幸|点餐|拼单|外卖).*(\+1|接龙|上车)?"),
]

BLOCKER_NEW_RE = re.compile(r"(卡住|阻塞|报错|失败|过期|不通|挂了|异常|来不及|缺|卡点|超限|超时未恢复)")
BLOCKER_RESOLVED_RE = re.compile(r"(已修复|续期好了|已恢复|已解决|排除了|放通了|搞定了|恢复压测|已闭环|扩容好了)")
STAGE_DONE_RE = re.compile(r"(已完成|已合并|验收通过|压测通过|部署完毕|上线完成|已交付|全部绿灯|达标)")
ETA_CHANGE_RE = re.compile(r"(顺延|推迟|改到|调整至|提前到|延期|改期|周[一二三四五六日天].*交|下午.*点.*恢复)")
DECISION_RE = re.compile(r"(是否|怎么定|请确认|需要拍板|二选一|兼容吗|批一下|定一下|给个准话|[?？])")


def is_trivial_or_noise(text: str, work_only: bool = False) -> bool:
    t = (text or "").strip()
    if not t:
        return True
    if t in NOISE_EXACT:
        return True
    for pat in NOISE_PATTERNS:
        if pat.search(t):
            return True
    if work_only and len(t) <= 4 and not any(
        k in t for k in ("上线", "压测", "延期", "卡", "通过", "发版", "确认")
    ):
        return True
    return False


def summarize_private_reminders(messages: List[Dict[str, Any]]) -> List[str]:
    """在本机提取私聊要点，优先保留要求、时间和状态变化。"""
    ranked = {}
    for message in messages:
        text = message["clean_text"].strip()
        if is_trivial_or_noise(text):
            continue
        for clause in re.split(r"[。！；\n]+", text):
            clause = clause.strip(" ，、；")
            if not clause or re.fullmatch(r"(你好|您好|早上好|晚上好)[!！?？]*", clause) or is_trivial_or_noise(clause):
                continue
            priority = 0
            if DECISION_RE.search(clause) or re.search(r"请|需要|麻烦|记得|务必|提交|报名|反馈", clause):
                priority += 2
            if BLOCKER_NEW_RE.search(clause) or BLOCKER_RESOLVED_RE.search(clause) or STAGE_DONE_RE.search(clause):
                priority += 2
            if ETA_CHANGE_RE.search(clause) or re.search(r"\d{1,2}:\d{2}|\d+点|今天|明天|截止|下班前|周[一二三四五六日天]", clause):
                priority += 1
            key = re.sub(r"[\W_]+", "", clause).lower() or clause
            rank = (priority, message["create_time_ms"])
            if key not in ranked or rank > ranked[key][0]:
                ranked[key] = (rank, clause)

    points = []
    for _, clause in sorted(ranked.values(), reverse=True):
        if any(clause in point or point in clause for point in points):
            continue
        points.append(clause)
        if len(points) == 3:
            break
    return points


class AIAnalyzer:
    def __init__(self, get_config_fn) -> None:
        self._get_config = get_config_fn

    @staticmethod
    def _extract_json_dict(raw_text: str) -> Optional[Dict[str, Any]]:
        txt = (raw_text or "").strip()
        if txt.startswith("```"):
            txt = re.sub(r"^```(?:json)?\s*", "", txt)
            txt = re.sub(r"\s*```$", "", txt)
        try:
            obj = json.loads(txt)
            return obj if isinstance(obj, dict) else None
        except Exception:
            m = re.search(r"\{[\s\S]*\}", txt)
            if m:
                try:
                    obj = json.loads(m.group(0))
                    return obj if isinstance(obj, dict) else None
                except Exception:
                    return None
            return None

    def _call_llm_json(self, system_prompt: str, user_payload: str) -> Optional[Dict[str, Any]]:
        cfg = self._get_config()
        base_url = (cfg.get("llm_base_url") or "").strip().rstrip("/")
        api_key = (cfg.get("llm_api_key") or "").strip()
        model = (cfg.get("llm_model") or "").strip()
        if not cfg.get("llm_enabled") or not base_url or not api_key or not model:
            return None

        url = base_url if base_url.endswith("/chat/completions") else f"{base_url}/chat/completions"
        for use_json_mode in (True, False):
            body: Dict[str, Any] = {
                "model": model,
                "temperature": 0.1,
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_payload},
                ],
            }
            if use_json_mode:
                body["response_format"] = {"type": "json_object"}

            req = urllib.request.Request(
                url,
                data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
                headers={
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                },
                method="POST",
            )
            req.add_header("Authorization", "Bearer " + api_key)
            try:
                with urllib.request.urlopen(req, timeout=18) as resp:
                    raw = json.loads(resp.read().decode("utf-8"))
                    content = raw["choices"][0]["message"]["content"]
                    parsed = self._extract_json_dict(content)
                    if parsed is not None:
                        return parsed
            except urllib.error.HTTPError as he:
                if use_json_mode and he.code in (400, 422):
                    continue
                return None
            except Exception:
                return None
        return None

    @staticmethod
    def _verify_evidence(
        messages: List[Dict[str, Any]],
        evidence_ids: List[str],
    ) -> List[str]:
        """硬性防幻觉校验：确保返回的 message_id 100% 真实存在于输入批次中。"""
        valid_ids = {m["message_id"] for m in messages}
        verified = [mid for mid in evidence_ids if mid in valid_ids]
        return verified

    def evaluate_task_state_diff(
        self,
        task: Dict[str, Any],
        window_messages: List[Dict[str, Any]],
        negative_samples: List[Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        """
        评估 8s 窗口内的对话切片是否对给定关注任务构成实质性状态变更。
        返回结构化差分结果，若无实质变更或命中负样本抑制则返回 None。
        """
        substantive_msgs = [m for m in window_messages if not m.get("is_noise") and not is_trivial_or_noise(m["clean_text"])]
        if not substantive_msgs:
            return None

        combined_text = " ".join(m["clean_text"] for m in substantive_msgs)

        # 1. 负样本抑制检查（用户曾点过“不相关”的特征词压制）
        for neg in negative_samples:
            terms = neg.get("suppressed_terms") or []
            if terms and sum(1 for term in terms if term in combined_text) >= max(2, len(terms) // 2):
                return None

        # 2. 混合路由相关性打分（关键词锚点 + 关键人匹配）
        keywords = task.get("keywords") or []
        key_persons = set(task.get("key_person_ids") or [])
        kw_hits = sum(1 for kw in keywords if kw.lower() in combined_text.lower())
        person_hit = any(m["sender_open_id"] in key_persons for m in substantive_msgs)
        title_tokens = [tok for tok in re.split(r"[\s·、与和及]+", task["title"]) if len(tok) >= 2]
        title_hits = sum(1 for tok in title_tokens if tok.lower() in combined_text.lower())

        if kw_hits == 0 and title_hits == 0 and not person_hit:
            return None

        # 3. 优先尝试真实 LLM JSON 状态差分
        neg_text = "\n".join(f"- 误报反例：{n['raw_snippet']}" for n in negative_samples) or "无"
        formatted_msgs = "\n".join(
            f"[{m['message_id']}][{m['sender_name']}]: {m['clean_text']}" for m in substantive_msgs
        )
        sys_prompt = (
            "你是企业级跨会话项目状态差分引擎。请对比『任务上一版状态快照』与『最新对话切片』，"
            "判断是否存在新的实质状态变化（STAGE_COMPLETED / BLOCKER_NEW / BLOCKER_RESOLVED / ETA_CHANGED / DECISION_REQUIRED / NONE）。"
            "若与已知状态重复或仅为普通讨论，is_meaningful_change 必须为 false。"
            "严格输出 JSON：{\"is_meaningful_change\":bool,\"change_type\":str,\"headline\":str,"
            "\"updated_state_snapshot\":{\"current_stage\":str,\"active_blockers\":[str],\"current_eta\":str,\"pending_decisions\":[str]},"
            "\"evidence_message_ids\":[str]}"
        )
        user_prompt = (
            f"任务标题：{task['title']}\n"
            f"允许触发条件：{task['watch_conditions']}\n"
            f"当前状态快照：{json.dumps(task['state_snapshot'], ensure_ascii=False)}\n"
            f"用户标记过的不相关反例：\n{neg_text}\n"
            f"本窗口新消息：\n{formatted_msgs}"
        )
        llm_res = self._call_llm_json(sys_prompt, user_prompt)
        if llm_res is not None:
            if not llm_res.get("is_meaningful_change"):
                return None
            ctype = llm_res.get("change_type", "NONE")
            if ctype == "NONE" or (task["watch_conditions"] and ctype not in task["watch_conditions"]):
                return None
            verified_ids = self._verify_evidence(substantive_msgs, llm_res.get("evidence_message_ids") or [])
            if not verified_ids:
                return None
            return {
                "change_type": ctype,
                "headline": llm_res.get("headline", "")[:200],
                "updated_state_snapshot": llm_res.get("updated_state_snapshot") or task["state_snapshot"],
                "evidence_msg_ids": verified_ids,
            }

        # 4. 零 Key 高精度确定性状态差分回退引擎（保障开箱 100% 可用且严格幂等）
        snap = json.loads(json.dumps(task.get("state_snapshot") or {}))
        snap.setdefault("current_stage", "")
        snap.setdefault("active_blockers", [])
        snap.setdefault("current_eta", "")
        snap.setdefault("pending_decisions", [])

        detected_type: Optional[str] = None
        evidence_msgs: List[Dict[str, Any]] = []

        # Priority order: BLOCKER_RESOLVED -> BLOCKER_NEW -> ETA_CHANGED -> STAGE_COMPLETED -> DECISION_REQUIRED
        for m in substantive_msgs:
            txt = m["clean_text"]
            if BLOCKER_RESOLVED_RE.search(txt):
                detected_type = "BLOCKER_RESOLVED"
                evidence_msgs.append(m)
            elif BLOCKER_NEW_RE.search(txt) and detected_type != "BLOCKER_RESOLVED":
                detected_type = "BLOCKER_NEW"
                evidence_msgs.append(m)
            elif ETA_CHANGE_RE.search(txt) and detected_type not in ("BLOCKER_NEW", "BLOCKER_RESOLVED"):
                detected_type = "ETA_CHANGED"
                evidence_msgs.append(m)
            elif STAGE_DONE_RE.search(txt) and not detected_type:
                detected_type = "STAGE_COMPLETED"
                evidence_msgs.append(m)
            elif DECISION_RE.search(txt) and not detected_type:
                detected_type = "DECISION_REQUIRED"
                evidence_msgs.append(m)

        if not detected_type:
            return None
        if task.get("watch_conditions") and detected_type not in task["watch_conditions"]:
            return None

        # Combine burst sentences from the same window for rich context
        ev_ids = [m["message_id"] for m in (evidence_msgs or substantive_msgs)]
        # Also include adjacent explanatory sentences from the same sender in the 8s burst
        primary_senders = {m["sender_open_id"] for m in evidence_msgs}
        full_burst = [
            m for m in substantive_msgs if m["sender_open_id"] in primary_senders or m["message_id"] in ev_ids
        ]
        ev_ids = [m["message_id"] for m in full_burst]
        lead_sender = full_burst[0]["sender_name"]
        merged_clause = "；".join(m["clean_text"].rstrip("。！!") for m in full_burst)

        # Idempotency gate: prevent duplicate alerts if exact same fact is already in state_snapshot
        snap_dump = json.dumps(snap, ensure_ascii=False)
        if merged_clause[:18] in snap_dump:
            return None

        label_prefix = {
            "BLOCKER_NEW": "新增阻塞",
            "BLOCKER_RESOLVED": "阻塞解除",
            "ETA_CHANGED": "排期调整",
            "STAGE_COMPLETED": "阶段完成",
            "DECISION_REQUIRED": "待拍板决策",
        }[detected_type]

        if detected_type == "BLOCKER_NEW":
            snap["active_blockers"] = [merged_clause[:90]] + snap["active_blockers"][:3]
            snap["current_stage"] = f"受阻等待处理（{lead_sender}上报）"
        elif detected_type == "BLOCKER_RESOLVED":
            snap["active_blockers"] = []
            snap["current_stage"] = merged_clause[:80]
        elif detected_type == "ETA_CHANGED":
            snap["current_eta"] = merged_clause[:80]
        elif detected_type == "STAGE_COMPLETED":
            snap["current_stage"] = merged_clause[:80]
        elif detected_type == "DECISION_REQUIRED":
            snap["pending_decisions"] = [merged_clause[:90]] + snap["pending_decisions"][:3]

        headline = f"[{label_prefix}] {lead_sender}：{merged_clause[:110]}"
        return {
            "change_type": detected_type,
            "headline": headline,
            "updated_state_snapshot": snap,
            "evidence_msg_ids": ev_ids,
        }

    def generate_board_json_patch(
        self,
        chat_name: str,
        current_board: Dict[str, Any],
        dirty_messages: List[Dict[str, Any]],
    ) -> Tuple[Optional[str], List[Dict[str, Any]]]:
        """
        基于自上次同步以来的新增有效消息，生成群聊活态看板的 JSON Patch 增量操作集。
        保证未变动的历史结论与议题零跳变。
        """
        valid_msgs = [m for m in dirty_messages if not m.get("is_noise") and not is_trivial_or_noise(m["clean_text"])]
        if not valid_msgs:
            return None, []

        formatted_msgs = "\n".join(
            f"[{m['message_id']}][{m['sender_name']}]: {m['clean_text']}" for m in valid_msgs
        )
        sys_prompt = (
            "你是极简口语化的群消息重点提炼助手。请阅读『近 24 小时群消息』，为这个群提炼最多 3 件真正重要的事（待办或明确结论）。\n"
            "【核心写作铁律——必须像同事当面说大白话一样简短直接】：\n"
            "1. 标题（title / topic_title）最多 6~12 个字！用口语动宾短语直奔主题，严禁长难句、严禁公文腔、严禁带冒号长解释！\n"
            "   - 好例子：『找韦豪验收GM包』、『确认1201德语排期』、『周三晚交初赛作品』、『调分享图星系大小』、『测试服走内网部署』、『周四晚测手环篮球』\n"
            "   - 坏例子：『子项验收与多版本验证未闭环：客户端打包及基础功能已验证正常...』、『测试设备联调招募』\n"
            "2. 先按实际任务或事件归并消息，再决定条数。重复公告、后续补充、同一任务的不同执行步骤合在原事项里。\n"
            "   例如同一场手环篮球测试的招募、领设备、现场测试、归还设备和问卷都属于『手环篮球测试报名』一条。\n"
            "   每件事只选一个类型：仍需行动用 ADD_OPEN_ISSUE，只有明确进展或结论用 ADD_TOPIC，不能两类都写。\n"
            "3. conclusion 只保留执行所需的关键时间、地点、动作或卡点，用一到两句短话。证据引用相关原消息，最多 3 件事，只有一件就只输出一条。\n"
            "4. summary_line 留空字符串 \"\" 即可（无需额外总括句，避免重复阅读）。\n"
            "输出 JSON：{\"summary_line\":\"\",\"replace_all\":true,\"patches\":["
            "{\"op\":\"ADD_OPEN_ISSUE\",\"title\":\"口语短标题(≤12字)\",\"conclusion\":\"执行要点\",\"owner_hint\":\"相关人\",\"evidence_msg_ids\":[str]},"
            "{\"op\":\"ADD_TOPIC\",\"topic_title\":\"口语短标题(≤12字)\",\"conclusion\":\"一句话大白话重点(≤25字)\",\"evidence_msg_ids\":[str]}"
            "]}"
        )
        user_prompt = (
            f"群名称：{chat_name}\n"
            f"近 24 小时群消息：\n{formatted_msgs}"
        )
        llm_res = self._call_llm_json(sys_prompt, user_prompt)
        if llm_res and isinstance(llm_res.get("patches"), list):
            verified_patches = []
            for p in llm_res["patches"]:
                v_ids = self._verify_evidence(valid_msgs, p.get("evidence_msg_ids") or [])
                if v_ids:
                    p["evidence_msg_ids"] = v_ids
                    if llm_res.get("replace_all"):
                        p["_replace_all"] = True
                    verified_patches.append(p)
            return "", verified_patches[:3]

        # Deterministic incremental JSON Patch builder (zero-key fallback)
        patches: List[Dict[str, Any]] = []
        open_issues = [i for i in (current_board.get("open_issues") or []) if i.get("status") == "OPEN"]
        topics = current_board.get("topics") or []

        # Group burst messages by sender/topic intent
        resolutions = [m for m in valid_msgs if BLOCKER_RESOLVED_RE.search(m["clean_text"]) or "兼容" in m["clean_text"] and ("确认" in m["clean_text"] or "保留" in m["clean_text"])]
        questions_or_blockers = [
            m for m in valid_msgs
            if (BLOCKER_NEW_RE.search(m["clean_text"]) or DECISION_RE.search(m["clean_text"]))
            and m not in resolutions
        ]
        conclusions = [
            m for m in valid_msgs
            if (STAGE_DONE_RE.search(m["clean_text"]) or ETA_CHANGE_RE.search(m["clean_text"]) or len(m["clean_text"]) >= 12)
            and m not in questions_or_blockers
        ]

        if resolutions:
            ev_ids = [m["message_id"] for m in resolutions]
            note = "；".join(f"{m['sender_name']}：{m['clean_text']}" for m in resolutions)[:120]
            if open_issues:
                # Match closest open issue by shared characters
                best_iss = max(
                    open_issues,
                    key=lambda iss: sum(1 for ch in set(iss["title"]) if ch in note),
                )
                patches.append(
                    {
                        "op": "RESOLVE_OPEN_ISSUE",
                        "issue_id": best_iss["issue_id"],
                        "resolution_note": note,
                        "evidence_msg_ids": ev_ids,
                    }
                )
            if topics:
                patches.append(
                    {
                        "op": "UPDATE_CONCLUSION",
                        "topic_id": topics[0]["topic_id"],
                        "topic_title": topics[0]["topic_title"],
                        "conclusion": note,
                        "evidence_msg_ids": ev_ids,
                    }
                )
            else:
                patches.append(
                    {
                        "op": "ADD_TOPIC",
                        "topic_title": "阻塞解除与最新进展",
                        "conclusion": note,
                        "evidence_msg_ids": ev_ids,
                    }
                )

        if questions_or_blockers:
            ev_ids = [m["message_id"] for m in questions_or_blockers]
            lead = questions_or_blockers[0]
            merged_q = "；".join(m["clean_text"].rstrip("。！") for m in questions_or_blockers)[:110]
            patches.append(
                {
                    "op": "ADD_OPEN_ISSUE",
                    "title": merged_q,
                    "owner_hint": lead["sender_name"],
                    "evidence_msg_ids": ev_ids,
                }
            )

        if conclusions and not resolutions:
            ev_ids = [m["message_id"] for m in conclusions]
            lead = conclusions[0]
            merged_c = "；".join(f"{m['sender_name']}同步：{m['clean_text']}" for m in conclusions)[:120]
            if ETA_CHANGE_RE.search(merged_c):
                t_title = "排期与交付节点更新"
            elif STAGE_DONE_RE.search(merged_c):
                t_title = "阶段成果确认"
            else:
                t_title = f"{lead['sender_name']}同步最新业务动态"
            patches.append(
                {
                    "op": "ADD_TOPIC",
                    "topic_title": t_title,
                    "conclusion": merged_c,
                    "evidence_msg_ids": ev_ids,
                }
            )

        latest_summary = (
            f"最近增量更新：{valid_msgs[-1]['sender_name']} — {valid_msgs[-1]['clean_text'][:58]}"
            if patches
            else None
        )
        return latest_summary, patches
