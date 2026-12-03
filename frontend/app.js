const state = {
  config: {},
  larkCli: {},
  alerts: [],
  boards: [],
  engagementMap: {},
  tasks: [],
  followups: [],
  persons: [],
  chats: [],
  tab: "overview",
  inboxFilter: "UNREAD",
  notifyOn: false,
  activeDrawerChatId: "",
  inFeishuClient: /Feishu|Lark/i.test(navigator.userAgent || ""),
};

function selectPane(button) {
  const picker = button.closest(".pane-picker");
  picker.parentElement.dataset.pane = button.dataset.pane;
  picker.querySelectorAll("button").forEach((item) => {
    const selected = item === button;
    item.classList.toggle("active", selected);
    item.setAttribute("aria-pressed", String(selected));
  });
}

function configureMiniWindow() {
  const mini = new URLSearchParams(location.search).get("view") === "mini";
  const narrow = matchMedia("(max-width: 860px)");
  const updateLayout = () => document.documentElement.classList.toggle("compact-window", mini || narrow.matches);
  updateLayout();
  narrow.addEventListener("change", updateLayout);

  const launch = document.getElementById("openFeishuMini");
  const target = new URL("/", location.href);
  target.searchParams.set("view", "mini");
  const protocol = state.inFeishuClient ? "https:" : "feishu:";
  const params = new URLSearchParams({
    mode: "sidebar-semi",
    min_width: "380",
    max_width: "540",
    url: target.href,
  });
  launch.dataset.nativeHref = `${protocol}//applink.feishu.cn/client/web_url/open?${params}`;
  launch.dataset.demoHref = target.href;
  if (!mini) {
    launch.addEventListener("click", (event) => {
      if (state.config.source_mode !== "simulator") return;
      event.preventDefault();
      window.open(launch.href, "wma-demo-mini", "popup,width=380,height=680");
    });
  }
}

function esc(s) {
  const d = document.createElement("div");
  d.textContent = s == null ? "" : String(s);
  return d.innerHTML.replaceAll('"', "&quot;").replaceAll("'", "&#39;");
}

function fmtTime(ms) {
  if (!ms) return "";
  const d = new Date(ms);
  return d.toLocaleTimeString("zh-CN", { hour12: false, hour: "2-digit", minute: "2-digit" });
}

function avatarColorClass(str) {
  let h = 0;
  const s = String(str || "");
  for (let i = 0; i < s.length; i++) h = (h * 31 + s.charCodeAt(i)) >>> 0;
  return `c${(h % 4) + 1}`;
}

function stripLeadingTag(headline) {
  return String(headline || "").replace(/^\[(私聊|@我)\]\s*/, "");
}

function toast(msg) {
  const wrap = document.getElementById("toastStack");
  const el = document.createElement("div");
  el.className = "toast";
  el.textContent = msg;
  wrap.appendChild(el);
  setTimeout(() => el.remove(), 3200);
}

function feishuChatHref(chatId) {
  const protocol = state.inFeishuClient ? "https:" : "feishu:";
  return `${protocol}//applink.feishu.cn/client/chat/open?openChatId=${encodeURIComponent(chatId)}`;
}

function feishuChatLink(chatId) {
  if (state.config.source_mode === "simulator") {
    return `<button class="feishu-jump" onclick="openDrawer(${esc(JSON.stringify(chatId))}, '')">看会话 <span aria-hidden="true">↗</span></button>`;
  }
  return `<a class="feishu-jump" href="${feishuChatHref(chatId)}">去飞书 <span aria-hidden="true">↗</span></a>`;
}

async function api(path, options = {}) {
  const res = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  return res.json();
}

async function loadEngagementFallback() {
  try {
    const res = await fetch(`/engagement_snapshot.json?t=${Date.now()}`);
    if (res.ok) {
      const snap = await res.json();
      if (snap && typeof snap === "object") {
        state.engagementMap = snap;
      }
    }
  } catch (_) {}
}

function enrichAndSortBoards(rawBoards) {
  const enriched = (rawBoards || []).map((b) => {
    const fb = state.engagementMap[b.chat_id] || {};
    const mentionCnt =
      typeof b.mention_me_count === "number"
        ? b.mention_me_count
        : Number(fb.mention_me_count || 0);
    const speakCnt =
      typeof b.my_speak_count === "number"
        ? b.my_speak_count
        : Number(fb.my_speak_count || 0);
    const score = mentionCnt * 3 + speakCnt * 2;
    const openCnt = (b.open_issues || []).filter((i) => i.status === "OPEN").length;
    const isRich = (b.topics || []).length > 0 || openCnt > 0 || (b.dirty_msg_count || 0) > 0;
    return {
      ...b,
      mention_me_count: mentionCnt,
      my_speak_count: speakCnt,
      engagement_score: score,
      _isRich: isRich,
      _openCnt: openCnt,
    };
  });

  enriched.sort((a, b) => {
    if (Boolean(a.is_unread) !== Boolean(b.is_unread)) return a.is_unread ? -1 : 1;
    if (a._isRich !== b._isRich) return a._isRich ? -1 : 1;
    if (b.engagement_score !== a.engagement_score) return b.engagement_score - a.engagement_score;
    if (b.mention_me_count !== a.mention_me_count) return b.mention_me_count - a.mention_me_count;
    if (b.my_speak_count !== a.my_speak_count) return b.my_speak_count - a.my_speak_count;
    if (b._openCnt !== a._openCnt) return b._openCnt - a._openCnt;
    return (b.last_patched_at_ms || 0) - (a.last_patched_at_ms || 0);
  });
  return enriched;
}

async function bootstrap() {
  const [data] = await Promise.all([api("/api/bootstrap"), loadEngagementFallback()]);
  if (!data.ok) return;
  state.config = data.config || {};
  state.larkCli = data.lark_cli_status || {};
  state.alerts = data.inbox_cards || data.alerts || [];
  state.boards = enrichAndSortBoards(data.boards || []);
  state.tasks = data.tasks || [];
  state.followups = data.followups || [];
  state.persons = data.persons || [];
  state.chats = data.chats || [];
  renderAll();
}

function connectSSE() {
  const es = new EventSource("/api/events/stream");
  es.onmessage = (ev) => {
    try {
      const pkt = JSON.parse(ev.data);
      if (pkt.type === "scenario_status") {
        setDemoStatus(pkt.data.running, pkt.data.step);
      } else if (pkt.type === "alert_created" || pkt.type === "alert_merged") {
        const a = pkt.data.alert;
        toast(a.headline);
        if (state.notifyOn && "Notification" in window && Notification.permission === "granted") {
          const n = new Notification(a.chat_name, {
            body: a.headline,
            tag: a.alert_id,
            renotify: !pkt.data.silent_ring,
          });
          n.onclick = () => {
            window.focus();
            openDrawer(a.chat_id, (a.evidence_msg_ids || []).join(","));
          };
        }
        bootstrap();
      } else if (
        pkt.type === "boards_refreshed" ||
        pkt.type === "message_ingested" ||
        pkt.type === "tasks_updated" ||
        pkt.type === "alert_feedback" ||
        pkt.type === "board_read_changed" ||
        pkt.type === "workspace_reset"
      ) {
        bootstrap();
      }
    } catch (_) {}
  };
}

function renderAll() {
  const isRealFeishu = state.config.source_mode === "lark_cli";
  const demo = state.config.source_mode === "simulator";
  const syncedFiles = state.larkCli.synced_msg_files || 0;
  document.getElementById("statusText").textContent = isRealFeishu
    ? syncedFiles > 0
      ? `飞书实时同步 · ${state.chats.length} 会话`
      : "飞书已连接"
    : "本地演示模式";

  document.getElementById("btnToggleSim").classList.toggle("hidden", !demo);
  document.getElementById("demoBar").classList.toggle("hidden", !demo);
  if (!demo) document.getElementById("simBar").classList.add("hidden");
  document.getElementById("btnNotify").classList.toggle("hidden", state.inFeishuClient || demo);
  const launch = document.getElementById("openFeishuMini");
  launch.href = demo ? launch.dataset.demoHref : launch.dataset.nativeHref;
  launch.textContent = demo ? "小窗预览 ↗" : "飞书小窗 ↗";
  launch.classList.toggle("hidden", new URLSearchParams(location.search).get("view") === "mini");

  const count = document.getElementById("inboxCount");
  const unread = state.alerts.filter((a) => a.feedback_state === "UNREAD").length + state.followups.filter(needsAttention).length;
  document.getElementById("unreadBadge").textContent = unread;
  document.getElementById("unreadBadge").classList.toggle("hidden", unread === 0);
  count.textContent = `${unread} 条未读`;
  count.classList.toggle("hidden", unread === 0);
  for (const [id, total] of [
    ["miniInboxCount", unread],
    ["miniBoardsCount", state.boards.filter((board) => board.is_unread).length],
  ]) {
    const badge = document.getElementById(id);
    badge.textContent = total;
    badge.classList.toggle("hidden", total === 0);
  }

  renderInbox();
  renderFollowInbox();
  renderBoards();
  renderRules();
  renderSimOptions();
}

function alertBadgeMeta(a) {
  if (a.source_type === "MENTION_ME" || a.change_type === "MENTION_ME") {
    return { cls: "at", label: "@我" };
  }
  if (a.source_type === "DIRECT_P2P" || a.change_type === "DIRECT_MSG") {
    return { cls: "dm", label: "私聊" };
  }
  if (a.source_type === "WATCH_TASK") {
    return { cls: "task", label: "盯防任务" };
  }
  return { cls: "person", label: "关注同事" };
}

function renderInbox() {
  const box = document.getElementById("inboxList");
  const list = state.alerts.filter((a) =>
    state.inboxFilter === "UNREAD" ? a.feedback_state === "UNREAD" : true
  );

  if (!list.length) {
    if (state.followups.some(needsAttention)) { box.innerHTML = ""; return; }
    box.innerHTML = `<div class="empty-state">${state.inboxFilter === "UNREAD" ? "暂无未读提醒" : "暂无重点提醒"}</div>`;
    return;
  }

  box.innerHTML = list
    .map((a) => {
      const ev = (a.evidence_msg_ids || []).join(",");
      const isUnread = a.feedback_state === "UNREAD";
      const badge = alertBadgeMeta(a);
      const cleanBody = stripLeadingTag(a.headline);
      const summary = a.summary_points?.map((point) =>
        `<span class="private-point">${esc(stripLeadingTag(point))}</span>`
      ).join("");
      return `
        <div class="alert-card ${isUnread ? "" : "read"}"${a.alert_versions ? ` data-alert-versions="${encodeURIComponent(JSON.stringify(a.alert_versions))}"` : ""}>
          <div class="alert-top">
            <div class="alert-meta-left">
              <span class="badge-kind ${badge.cls}">${badge.label}</span>
              <span class="alert-chat-name">${esc(a.chat_name)}</span>
            </div>
            ${a.message_count > 1 ? `<span class="muted-note private-count">${a.message_count} 条</span>` : ""}
            <span class="muted-note">${fmtTime(a.src_msg_time_ms || a.delivered_at_ms)}</span>
            ${feishuChatLink(a.chat_id)}
          </div>
          <button class="alert-body" onclick="openDrawer(${esc(JSON.stringify(a.chat_id))}, ${esc(JSON.stringify(ev))}, this)">${summary || esc(cleanBody)}</button>
          <div class="alert-foot">
            <div class="alert-actions">
              ${
                isUnread
                  ? `
                  <button class="btn-ghost btn-sm mark-read" onclick="feedback(${esc(JSON.stringify(a.alert_id))}, 'KNOWN', this)">已读</button>
                  <button class="btn-ghost btn-sm secondary-action" onclick="feedback(${esc(JSON.stringify(a.alert_id))}, 'IRRELEVANT', this)">忽略</button>
                  `
                  : `<span class="muted-note">已处理</span>`
              }
            </div>
          </div>
        </div>
      `;
    })
    .join("");
}

function renderEngagementPills(b) {
  const pills = [];
  if (b.mention_me_count > 0) {
    pills.push(`<span class="pill-stat at" title="近期群内 @你 ${b.mention_me_count} 次">@我 ${b.mention_me_count}</span>`);
  }
  if (b.my_speak_count > 0) {
    pills.push(`<span class="pill-stat speak" title="近期你在群内发言 ${b.my_speak_count} 次">发言 ${b.my_speak_count}</span>`);
  }
  return pills.length ? `<span class="engage-pills">${pills.join("")}</span>` : "";
}

function renderBoards() {
  const box = document.getElementById("boardsList");
  document.getElementById("btnRefreshBoards").disabled = state.boards.length === 0;
  document.getElementById("btnMarkBoardsRead").disabled = !state.boards.some((board) => board.is_unread);
  if (!state.boards.length) {
    box.innerHTML = `<div class="empty-state">暂无开启汇总的飞书群聊</div>`;
    return;
  }

  const rich = state.boards.filter((board) => board._isRich);
  const idle = state.boards.filter((board) => !board._isRich);

  let html = rich
    .map((b) => {
      const openIssues = (b.open_issues || []).filter((i) => i.status === "OPEN");
      const remain = Math.max(0, 3 - openIssues.length);
      const cappedTopics = (b.topics || []).slice(0, remain);
      const initial = (b.avatar_tag || b.chat_name || "群").slice(0, 1);
      const colorCls = avatarColorClass(b.chat_id);

      const issuesHtml = openIssues
        .slice(0, 3)
        .map((i) => {
          const ev = (i.evidence_msg_ids || []).join(",");
          return `
            <div class="bullet-row open-issue">
              <button class="bullet-main bullet-trigger" onclick="openDrawer(${esc(JSON.stringify(b.chat_id))}, ${esc(JSON.stringify(ev))}, this)">
                <span class="issue-label">待办</span>
                <span class="bullet-title">${esc(i.title)}</span>
                ${i.just_updated ? `<span class="tag-new">刚刚更新</span>` : ""}
                ${i.conclusion ? `<span class="bullet-desc">${esc(i.conclusion)}</span>` : ""}
              </button>
              ${
                !i.linked_task_id
                  ? `<button class="btn-outline btn-sm" title="加入左侧重点提醒持续盯防" onclick="promoteIssue(${esc(JSON.stringify(b.chat_id))}, ${esc(JSON.stringify(i.issue_id))}, ${esc(JSON.stringify(i.title))})">盯防</button>`
                  : `<span class="muted-note">盯防中</span>`
              }
            </div>
          `;
        })
        .join("");

      const topicsHtml = cappedTopics
        .map((t) => {
          const ev = (t.evidence_msg_ids || []).join(",");
          return `
            <div class="bullet-row">
              <button class="bullet-main bullet-trigger" onclick="openDrawer(${esc(JSON.stringify(b.chat_id))}, ${esc(JSON.stringify(ev))}, this)">
                <span class="bullet-dot"></span>
                <span class="bullet-title">${esc(t.topic_title)}</span>
                ${t.just_updated ? `<span class="tag-new">新</span>` : ""}
                ${t.conclusion ? `<span class="bullet-desc">${esc(t.conclusion)}</span>` : ""}
              </button>
              <span class="muted-note source-hint" aria-hidden="true">原文 ↗</span>
            </div>
          `;
        })
        .join("");

      const waitingRow =
        !issuesHtml && !topicsHtml && b.dirty_msg_count > 0
          ? `<div class="bullet-row" onclick="refreshOne(${esc(JSON.stringify(b.chat_id))})"><span class="bullet-desc">有 ${b.dirty_msg_count} 条新消息待提炼，点击立即生成简版重点</span><span class="muted-note">提炼 ↻</span></div>`
          : "";

      const statusHint =
        b.dirty_msg_count > 0
          ? `${b.dirty_msg_count}条新消息`
          : b.last_patched_at_ms
          ? fmtTime(b.last_patched_at_ms)
          : "";

      return `
        <div class="group-card${b.is_unread ? " unread" : ""}">
          <div class="group-head">
            <div class="group-identity">
              <span class="group-avatar ${colorCls}">${esc(initial)}</span>
              <span class="group-title">${esc(b.chat_name)}</span>
              ${b.is_unread ? `<span class="group-unread">未读</span>` : ""}
              ${renderEngagementPills(b)}
            </div>
            <div class="group-head-actions">
              <span class="muted-note group-status">${esc(statusHint)}</span>
              ${b.read_cursor_ms ? `
                <button class="btn-ghost btn-sm ${b.is_unread ? "mark-read" : "secondary-action"}"
                        onclick="setBoardReadState(${esc(JSON.stringify(b.chat_id))}, ${b.is_unread ? b.read_cursor_ms : 0}, this)">
                  <span class="wide-action">${b.is_unread ? "标为已读" : "标为未读"}</span>
                  <span class="mini-action">${b.is_unread ? "已读" : "设未读"}</span>
                </button>` : ""}
              <button class="btn-ghost btn-sm secondary-action" title="刷新此群" aria-label="刷新此群" onclick="refreshOne(${esc(JSON.stringify(b.chat_id))})">
                <span class="wide-action">刷新</span><span class="mini-action" aria-hidden="true">↻</span>
              </button>
              ${feishuChatLink(b.chat_id)}
            </div>
          </div>
          <div class="bullet-list">
            ${issuesHtml}
            ${topicsHtml}
            ${waitingRow}
          </div>
        </div>
      `;
    })
    .join("");

  if (idle.length) {
    const openAttr = rich.length === 0 ? "open" : "";
    html += `
      <details class="idle-fold" ${openAttr}>
        <summary>
          <span>近 24 小时无重点事项的群聊 (${idle.length})</span>
          <span aria-hidden="true">⌄</span>
        </summary>
        <div class="idle-list">
          ${idle
            .map(
              (b) => `
              <div class="compact-chat-row">
                <div class="group-identity">
                  <span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${esc(b.chat_name)}</span>
                  ${renderEngagementPills(b)}
                </div>
                <div class="group-head-actions">
                  <button class="btn-ghost btn-sm" onclick="openDrawer(${esc(JSON.stringify(b.chat_id))}, '')">记录</button>
                  ${feishuChatLink(b.chat_id)}
                </div>
              </div>
            `
            )
            .join("")}
        </div>
      </details>
    `;
  }

  box.innerHTML = html;
}

function renderRules() {
  const tBox = document.getElementById("tasksList");
  tBox.innerHTML = state.tasks.length
    ? state.tasks
        .map((t) => {
          const snap = t.state_snapshot || {};
          const chatsStr = (t.bound_chats || []).map((c) => c.chat_name).join("、");
          return `
            <div class="alert-card task-card">
              <h3>${esc(t.title)}</h3>
              <div class="task-facts">
                <span class="muted-note">进展</span><span>${esc(snap.current_stage || "监控中")}</span>
                ${chatsStr ? `<span class="muted-note">关联</span><span class="muted-note">${esc(chatsStr)}</span>` : ""}
              </div>
              <div class="task-actions">
                <button class="btn-primary-soft" data-new-follow="${esc(t.task_id)}">帮我盯一下</button>
                <button class="btn-ghost btn-sm" onclick="delTask(${esc(JSON.stringify(t.task_id))})">删除</button>
              </div>
              ${state.followups.filter(a => a.task_id === t.task_id).map(followRow).join("")}
            </div>
          `;
        })
        .join("")
    : `<div class="empty-state">点击「+ 新建任务」，可跨多个群跟进同一件事</div>`;

  const pBox = document.getElementById("personsList");
  pBox.innerHTML = state.persons.length
    ? state.persons
        .map(
          (p) => `
          <div class="compact-chat-row">
            <div>
              <strong>${esc(p.target_name)}</strong>
              <span class="muted-note" style="margin-left:6px;">${
                p.filter_mode === "WORK_ONLY" ? "仅工作相关" : "群内发言即提醒"
              }</span>
            </div>
            <button class="btn-ghost btn-sm" onclick="delPerson(${esc(JSON.stringify(p.person_rule_id))})">移除</button>
          </div>
        `
        )
        .join("")
    : `<div class="empty-state">私聊与 @你 已默认自动提醒<br/><span class="muted-note">这里可额外添加重点关注的群成员</span></div>`;

  document.getElementById("chatsCountHint").textContent = `共 ${state.chats.length} 个`;
  const cBox = document.getElementById("chatsList");
  cBox.innerHTML = state.chats
    .map(
      (c) => `
      <div class="compact-chat-row">
        <div style="min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">
          <span>${esc(c.chat_name)}</span>
          <span class="muted-note">(${c.total_messages || 0}条)</span>
        </div>
        <div style="display:flex;gap:10px;flex-shrink:0;font-size:12px;">
          <label class="check-row"><input type="checkbox" ${
            c.enable_event_track ? "checked" : ""
          } onchange="toggleTrack(${esc(JSON.stringify(c.chat_id))},'enable_event_track',this.checked)" />提醒</label>
          <label class="check-row"><input type="checkbox" ${
            c.enable_digest_track ? "checked" : ""
          } onchange="toggleTrack(${esc(JSON.stringify(c.chat_id))},'enable_digest_track',this.checked)" />汇总</label>
        </div>
      </div>
    `
    )
    .join("");
}

function renderSimOptions() {
  const sel = document.getElementById("simChatSelect");
  if (!sel) return;
  const prev = sel.value;
  sel.innerHTML = state.chats
    .map((c) => `<option value="${esc(c.chat_id)}">${esc(c.chat_name)}</option>`)
    .join("");
  if (prev && state.chats.some((c) => c.chat_id === prev)) sel.value = prev;
}

async function openDrawer(chatId, evidenceCsv, summaryButton) {
  state.activeDrawerChatId = chatId;
  const drawer = document.getElementById("contextDrawer");
  const box = document.getElementById("drawerMessages");
  const title = document.getElementById("drawerChatName");
  const mode = document.getElementById("drawerChatMode");
  const privatePoints = summaryButton?.querySelectorAll(".private-point");
  const hasPrivatePoints = Boolean(privatePoints?.length);
  const summaryTitle = hasPrivatePoints ? "私聊重点" : summaryButton?.querySelector(".bullet-title")?.textContent || "";
  const showSummary = hasPrivatePoints || (summaryTitle && document.documentElement.classList.contains("compact-window"));
  if (showSummary) {
    document.getElementById("drawerSummaryTitle").textContent = summaryTitle;
    document.getElementById("drawerSummaryText").textContent =
      hasPrivatePoints ? Array.from(privatePoints, (point) => point.textContent).join("\n")
        : summaryButton.querySelector(".bullet-desc")?.textContent || "";
  }
  document.getElementById("drawerSummary").classList.toggle("hidden", !showSummary);
  title.textContent = state.chats.find((chat) => chat.chat_id === chatId)?.chat_name || "会话记录";
  mode.textContent = "";
  box.textContent = "正在加载原消息…";
  const launch = document.getElementById("drawerFeishuLink");
  const demo = state.config.source_mode === "simulator";
  launch.classList.toggle("hidden", demo);
  if (demo) launch.removeAttribute("href");
  else launch.href = feishuChatHref(chatId);
  drawer.classList.remove("hidden");
  document.getElementById("drawerScroll").scrollTop = 0;
  const data = await api(
    `/api/context?chat_id=${encodeURIComponent(chatId)}&evidence_ids=${encodeURIComponent(evidenceCsv || "")}`
  );
  if (state.activeDrawerChatId !== chatId || !data.ok) return;
  const chat = data.chat || {};
  title.textContent = chat.chat_name || "会话记录";
  mode.textContent = chat.chat_mode === "p2p" ? "单聊" : "群聊";

  const msgs = data.messages || [];
  if (!msgs.length) {
    box.innerHTML = `<div class="empty-state">正在等待同步进程拉取该会话消息...</div>`;
    return;
  }
  box.innerHTML = msgs
    .map(
      (m) => `
      <div class="msg-item ${m.is_evidence ? "evidence" : ""}">
        <div class="msg-meta">
          <strong>${esc(m.sender_name)}</strong>
          <span>${fmtTime(m.create_time_ms)}</span>
        </div>
        ${m.reply_preview ? `<div class="muted-note" style="margin-bottom:3px;">↳ ${esc(m.reply_preview)}</div>` : ""}
        <div>${esc(m.clean_text)}</div>
      </div>
    `
    )
    .join("");
  const evEl = box.querySelector(".evidence");
  if (evEl && !showSummary) evEl.scrollIntoView({ behavior: "smooth", block: "center" });
}

async function feedback(alertId, action, button) {
  const encoded = button.closest(".alert-card").dataset.alertVersions;
  const target = encoded ? { alert_versions: JSON.parse(decodeURIComponent(encoded)) } : { alert_id: alertId };
  button.disabled = true;
  try {
    const response = await api("/api/alerts/feedback", {
      method: "POST",
      body: JSON.stringify({ ...target, action }),
    });
    if (!response.ok) toast(response.error || "更新提醒失败");
    await bootstrap();
  } catch (_) {
    toast("更新提醒失败，请重试");
  } finally {
    button.disabled = false;
  }
}

async function refreshOne(chatId) {
  toast("正在提炼口语简版重点...");
  await api("/api/boards/refresh", { method: "POST", body: JSON.stringify({ chat_id: chatId }) });
  await bootstrap();
}

function setDemoStatus(running, text) {
  document.getElementById("btnPlayDemo").disabled = running;
  document.getElementById("btnResetDemo").disabled = running;
  document.getElementById("demoStep").textContent = text;
}

async function setBoardReadState(chatId, throughMs, button) {
  await saveBoardReadState({ chat_id: chatId, through_ms: throughMs }, button);
}

async function saveBoardReadState(payload, button) {
  button.disabled = true;
  try {
    const response = await api("/api/boards/read-state", {
      method: "POST",
      body: JSON.stringify(payload),
    });
    if (!response.ok) toast(response.error || "更新阅读状态失败");
    else if (payload.boards) toast(`已处理 ${response.updated} 个群聊汇总`);
    await bootstrap();
  } catch (_) {
    toast("更新阅读状态失败，请重试");
  } finally {
    button.disabled = Boolean(payload.boards) && !state.boards.some((board) => board.is_unread);
  }
}

function promoteIssue(chatId, issueId, title) {
  openTaskModal({
    title: title.slice(0, 24),
    preselectChatId: chatId,
    fromBoardChatId: chatId,
    fromIssueId: issueId,
  });
}

function openTaskModal(prefill = {}) {
  document.getElementById("taskTitleInput").value = prefill.title || "";
  document.getElementById("taskKeywordsInput").value = prefill.keywords || "";
  document.getElementById("taskFromBoardChatId").value = prefill.fromBoardChatId || "";
  document.getElementById("taskFromIssueId").value = prefill.fromIssueId || "";
  document.getElementById("taskChatsCheckboxes").innerHTML = state.chats
    .map(
      (c) => `
      <label class="check-row">
        <input type="checkbox" value="${esc(c.chat_id)}" ${
          prefill.preselectChatId === c.chat_id ? "checked" : ""
        } />
        ${esc(c.chat_name)}
      </label>
    `
    )
    .join("");
  document.getElementById("taskModal").classList.remove("hidden");
}

async function delTask(id) {
  await api(`/api/tasks/${encodeURIComponent(id)}`, { method: "DELETE" });
  await bootstrap();
}

async function delPerson(id) {
  await api(`/api/persons/${encodeURIComponent(id)}`, { method: "DELETE" });
  await bootstrap();
}

async function toggleTrack(chatId, field, checked) {
  await api(`/api/chats/${encodeURIComponent(chatId)}`, {
    method: "PATCH",
    body: JSON.stringify({ [field]: checked ? 1 : 0 }),
  });
  await bootstrap();
}

document.addEventListener("DOMContentLoaded", () => {
  configureMiniWindow();
  document.addEventListener("keydown", (event) => {
    if (event.key === "Escape") document.getElementById("contextDrawer").classList.add("hidden");
  });

  document.querySelectorAll(".pane-picker button").forEach((button) => {
    button.addEventListener("click", () => selectPane(button));
  });
  bootstrap();
  connectSSE();

  document.querySelectorAll(".nav-tab").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(".nav-tab").forEach((item) => {
        item.classList.toggle("active", item === btn);
        item.setAttribute("aria-pressed", String(item === btn));
      });
      state.tab = btn.dataset.tab;
      document.getElementById("viewOverview").classList.toggle("hidden", state.tab !== "overview");
      document.getElementById("viewRules").classList.toggle("hidden", state.tab !== "rules");
    });
  });

  document.querySelectorAll("#inboxFilters .seg").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll("#inboxFilters .seg").forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      state.inboxFilter = btn.dataset.filter;
      renderInbox();
    });
  });

  document.getElementById("btnCloseDrawer").addEventListener("click", () => {
    document.getElementById("contextDrawer").classList.add("hidden");
  });

  document.getElementById("btnMarkBoardsRead").addEventListener("click", (event) => {
    const boards = state.boards
      .filter((board) => board.is_unread)
      .map((board) => ({ chat_id: board.chat_id, through_ms: board.read_cursor_ms }));
    if (boards.length) saveBoardReadState({ boards }, event.currentTarget);
  });

  document.getElementById("btnRefreshBoards").addEventListener("click", async () => {
    toast("正在更新群聊汇总…");
    const res = await api("/api/boards/refresh", { method: "POST", body: JSON.stringify({}) });
    toast(`已更新 ${(res.patched_chats || []).length} 个群聊`);
    await bootstrap();
  });

  document.getElementById("btnNotify").addEventListener("click", async () => {
    if (!("Notification" in window)) return toast("当前浏览器不支持系统通知");
    const perm = await Notification.requestPermission();
    if (perm === "granted") {
      state.notifyOn = true;
      document.getElementById("btnNotify").textContent = "通知已开";
      toast("桌面通知已开启");
    }
  });

  document.getElementById("btnToggleSim").addEventListener("click", () => {
    document.getElementById("simBar").classList.toggle("hidden");
  });

  document.getElementById("btnPlayDemo").addEventListener("click", async () => {
    setDemoStatus(true, "正在准备演示…");
    try {
      const response = await api("/api/simulate/scenario", { method: "POST", body: "{}" });
      if (!response.started && !response.reason) {
        setDemoStatus(false, response.error || "演示未启动，可重试。");
      }
    } catch (_) {
      setDemoStatus(false, "演示未启动，可重试。");
    }
  });

  document.getElementById("btnResetDemo").addEventListener("click", async () => {
    document.getElementById("btnResetDemo").disabled = true;
    try {
      const response = await api("/api/simulate/reset", { method: "POST", body: "{}" });
      if (!response.ok) {
        toast(response.error || "重置失败");
        return;
      }
      document.getElementById("contextDrawer").classList.add("hidden");
      setDemoStatus(false, "准备就绪 · 示例数据已重置");
      await bootstrap();
    } catch (_) {
      toast("重置失败，请重试");
    } finally {
      document.getElementById("btnResetDemo").disabled = document.getElementById("btnPlayDemo").disabled;
    }
  });

  document.getElementById("btnSendSim").addEventListener("click", async () => {
    const text = document.getElementById("simMsgInput").value.trim();
    const senderName = document.getElementById("simSenderInput").value.trim() || "成员";
    const chatId = document.getElementById("simChatSelect").value;
    if (!text) return;
    document.getElementById("simMsgInput").value = "";
    await api("/api/simulate/message", {
      method: "POST",
      body: JSON.stringify({
        chat_id: chatId,
        sender_open_id: `ou_${senderName}`,
        sender_name: senderName,
        sender_role: "",
        text,
        flush_task_window_immediately: true,
      }),
    });
  });

  document.getElementById("btnOpenTaskModal").addEventListener("click", () => openTaskModal());
  document.getElementById("btnSubmitTask").addEventListener("click", async () => {
    const title = document.getElementById("taskTitleInput").value.trim();
    const kws = document.getElementById("taskKeywordsInput").value.split(/[,，\s]+/).filter(Boolean);
    const chatIds = Array.from(document.querySelectorAll("#taskChatsCheckboxes input:checked")).map(
      (el) => el.value
    );
    const res = await api("/api/tasks", {
      method: "POST",
      body: JSON.stringify({
        title,
        keywords: kws,
        priority: 1,
        chat_ids: chatIds,
        from_board_chat_id: document.getElementById("taskFromBoardChatId").value || undefined,
        from_issue_id: document.getElementById("taskFromIssueId").value || undefined,
      }),
    });
    if (!res.ok) return toast(res.error || "请填写任务名并勾选会话");
    document.getElementById("taskModal").classList.add("hidden");
    await bootstrap();
  });

  document.getElementById("btnOpenPersonModal").addEventListener("click", () => {
    document.getElementById("personNameInput").value = "";
    const p2pNames = state.chats.filter((c) => c.chat_mode === "p2p").map((c) => c.chat_name);
    document.getElementById("personQuickChips").innerHTML = p2pNames
      .slice(0, 8)
      .map(
        (n) =>
          `<span class="chip" onclick="document.getElementById('personNameInput').value=${esc(JSON.stringify(n))}">+ ${esc(n)}</span>`
      )
      .join("");
    document.getElementById("personModal").classList.remove("hidden");
  });

  document.getElementById("btnSubmitPerson").addEventListener("click", async () => {
    const name = document.getElementById("personNameInput").value.trim();
    const filterMode = document.getElementById("personFilterSelect").value;
    if (!name) return toast("请输入同事姓名");
    await api("/api/persons", {
      method: "POST",
      body: JSON.stringify({ target_name: name, target_open_id: `name:${name}`, filter_mode: filterMode }),
    });
    document.getElementById("personModal").classList.add("hidden");
    await bootstrap();
  });

  document.querySelectorAll("[data-close]").forEach((btn) => {
    btn.addEventListener("click", () => document.getElementById(btn.dataset.close).classList.add("hidden"));
  });
});

window.openDrawer = openDrawer;
window.feedback = feedback;
window.refreshOne = refreshOne;
window.promoteIssue = promoteIssue;
window.delTask = delTask;
window.delPerson = delPerson;
window.toggleTrack = toggleTrack;
