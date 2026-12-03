const followEl = id => document.getElementById(id);
const stepLabel = {signal: "指定人员发言后通知", ask: "到点询问进展", forward: "收到结果后转交"};
const stepState = {waiting:"等待触发", review:"待你确认", sending:"发送中", sent:"已送达飞书",
  simulated:"已模拟发送", skipped:"已看到完成消息，已取消询问", cancelled:"已取消", check:"请核对发送情况",
  unavailable:"飞书已拒绝私聊", workflow_submitted:"飞书工作流已受理"};
let followEditor = null;

const mentionBox = followEl("mentionList");
const instruction = followEl("followText");
let directoryRequest;
let suggestions = [];
let activeMention = 0;
let mentionRevision = 0;

function directoryItems() {
  directoryRequest ||= api("/api/followups/mentions",{method:"POST",body:"{}"})
    .then(data=>{
      if (!data.ok) throw new Error("候选加载失败");
      return data.items;
    }).catch(err=>{ directoryRequest=null; throw err; });
  return directoryRequest;
}

function hideMentions() {
  mentionRevision++;
  suggestions = [];
  activeMention = 0;
  mentionBox.replaceChildren();
  mentionBox.classList.add("hidden");
  instruction.removeAttribute("aria-activedescendant");
}

function mentionRange() {
  const sel = window.getSelection();
  if (!sel.rangeCount || !sel.isCollapsed || !instruction.contains(sel.focusNode)) return null;
  let node = sel.focusNode, end = sel.focusOffset;
  if (node.nodeType===Node.ELEMENT_NODE) {
    node=node.childNodes[end-1];
    end=node?.textContent.length;
  }
  if (node?.nodeType!==Node.TEXT_NODE || node.parentElement.closest(".mention-chip")) return null;
  const match=node.data.slice(0,end).match(/[@＠]([^\n@＠，。；：,;:〔〕]{0,50})$/u);
  if (!match) return null;
  const range=document.createRange();
  range.setStart(node,end-match[0].length);
  range.setEnd(node,end);
  return {range,query:match[1].trim().toLowerCase()};
}

function instructionText(node=instruction) {
  if (node.nodeType===Node.TEXT_NODE) return node.data;
  if (node.dataset.token) return node.dataset.token;
  if (node.tagName==="BR") return "\n";
  return (node.tagName==="DIV" && node!==instruction ? "\n" : "") +
    Array.from(node.childNodes,instructionText).join("");
}

async function suggestMentions() {
  hideMentions();
  const range = mentionRange();
  if (!range || followEditor?.stage!=="draft" || followEl("followModal").classList.contains("hidden")) return;
  const revision = mentionRevision;
  try {
    const items = await directoryItems();
    if (revision!==mentionRevision || document.activeElement!==instruction) return;
    const matches = items.filter(item=>item.name.toLowerCase().includes(range.query));
    suggestions = ["ou_","oc_"].flatMap(type=>matches.filter(i=>i.id.startsWith(type)).slice(0,range.query?8:4));
    mentionBox.innerHTML = suggestions.map((item,i)=>
      `<button type="button" role="option" id="mentionChoice${i}" aria-selected="${i===0}" data-index="${i}"><span>${esc(item.name)}</span><small>${item.id.startsWith("ou_")?"人员":"来源群聊"}${item.token.includes("〔")?" · "+esc(item.id.slice(-6)):""}</small></button>`
    ).join("") || "没有匹配的已同步人员或群聊";
    mentionBox.classList.remove("hidden");
    if (suggestions.length) instruction.setAttribute("aria-activedescendant","mentionChoice0");
  } catch {
    if (revision===mentionRevision) followEl("followError").textContent="候选加载失败，可以直接输入姓名。";
  }
}

function chooseMention(index) {
  const match=mentionRange(), item=suggestions[index];
  if (!match || !item) return;
  const chip=document.createElement("span");
  chip.className="mention-chip";
  chip.contentEditable="false";
  chip.dataset.token=item.token;
  chip.textContent="@"+item.name;
  chip.title=item.token.includes("〔") ? item.name+" · "+item.id.slice(-6) : item.name;
  const space=document.createTextNode(" ");
  const fragment=document.createDocumentFragment();
  fragment.append(chip,space);
  match.range.deleteContents();
  match.range.insertNode(fragment);
  hideMentions();
  instruction.focus();
  window.getSelection().collapse(space,1);
}
followEl("insertMention").onmousedown=e=>e.preventDefault();
followEl("insertMention").onclick=()=>{
  instruction.focus();
  const sel=window.getSelection();
  if (!instruction.contains(sel.focusNode)) sel.collapse(instruction,instruction.childNodes.length);
  if (!mentionRange()) document.execCommand("insertText",false,"@");
  suggestMentions();
};
instruction.addEventListener("input", e=>{if (!e.isComposing) suggestMentions();});
instruction.addEventListener("compositionend",suggestMentions);
instruction.addEventListener("click",suggestMentions);
instruction.addEventListener("blur",e=>{if (!mentionBox.contains(e.relatedTarget)) hideMentions();});
mentionBox.addEventListener("mousedown",e=>e.preventDefault());
mentionBox.addEventListener("click",e=>{
  const button=e.target.closest("button");
  if (button) chooseMention(Number(button.dataset.index));
});
instruction.addEventListener("keydown",e=>{
  if (e.isComposing || e.keyCode===229 || mentionBox.classList.contains("hidden")) return;
  if (e.key==="Escape") {hideMentions(); return;}
  if (!suggestions.length || !["ArrowDown","ArrowUp","Enter"].includes(e.key)) return;
  e.preventDefault();
  if (e.key==="Enter") return chooseMention(activeMention);
  activeMention=(activeMention+(e.key==="ArrowDown"?1:-1)+suggestions.length)%suggestions.length;
  [...mentionBox.children].forEach((el,i)=>el.setAttribute("aria-selected",String(i===activeMention)));
  const active=mentionBox.children[activeMention];
  instruction.setAttribute("aria-activedescendant",active.id);
  active.scrollIntoView({block:"nearest"});
});

function needsAttention(action) {
  return ["review","check","unavailable"].includes(action.status);
}

function followRow(a) {
  const date = a.due_ms ? new Date(a.due_ms).toLocaleString("zh-CN",{month:"numeric",day:"numeric",hour:"2-digit",minute:"2-digit"}) + " · " : "";
  return `<section class="follow-row"><strong>${stepLabel[a.kind]} · ${stepState[a.status]}</strong>
    ${a.semantic ? `<span>${a.speaker_name ? esc(a.speaker_name)+"确认：" : "等待："}${esc(a.topic)}</span>` : a.kind==="signal" ? `<span>${esc(a.speaker_name || "指定人员")}说「${esc(a.topic)}」</span>` : ""}
    <span>${date}${esc(a.target_name)} · ${a.mode === "auto" ? "自动执行" : "发送前确认"}${a.delivery==="base_workflow"?" · 多维表格助手":""}</span>
    ${a.semantic && a.reason ? `<span>${esc(a.reason)}</span>` : ""}
    ${a.task_detail ? `<span>具体事项：${esc(a.task_detail)}</span>` : ""}
    ${a.error ? `<span>${a.shared_url ? "云盘文件已定向共享。 " : a.forwarded ? "报告文件已送达。 " : ""}${esc(a.error)}</span>` : ""}
    ${a.status==="unavailable" && a.kind==="signal" && a.mode==="auto" ? "<span>可用范围恢复后，助手会自动补发这条通知。</span>" : ""}
    <div>${a.evidence ? `<button class="btn-ghost btn-sm" data-follow-evidence="${a.id}">查看原消息</button>` : ""}
    ${a.status === "review" ? `<button class="btn-primary-soft" data-review-follow="${a.id}">查看并发送</button>` : ""}
    ${a.status === "unavailable" ? `<button class="btn-primary-soft" data-retry-follow="${a.id}">重试发送</button>` : ""}
    ${a.status === "waiting" ? `<button class="btn-ghost btn-sm" data-mode-follow="${a.id}">${a.mode==="auto"?"改为发送前确认":"改为自动发送"}</button>` : ""}
    ${["waiting","review","check","unavailable"].includes(a.status) ? `<button class="btn-ghost btn-sm" data-cancel-follow="${a.id}">${a.status==="check"?"结束此步":"取消此步"}</button>` : ""}</div></section>`;
}

function renderFollowInbox() {
  followEl("followInbox").innerHTML = state.followups.filter(needsAttention).map(a =>
    `<div class="alert-card"><b>${esc(state.tasks.find(t=>t.task_id===a.task_id)?.title || "任务推进")}</b>${followRow(a)}</div>`
  ).join("");
}

function showDraftSpeaker(editor) {
  const field=followEl("draftSpeaker");
  field.innerHTML=personSearchMarkup("draft","speaker","监听谁的发言","可先搜索姓名，留空则从描述识别");
  const input=field.querySelector("input[type=search]");
  async function load() {
    try {
      const people=(await directoryItems()).filter(p=>p.id.startsWith("ou_"));
      if (!input.isConnected || followEditor!==editor) return;
      bindPersonSearch(field,"speaker",people,editor.speaker,false);
      if (document.activeElement===input) input.onfocus();
    } catch {
      if (input.isConnected) followEl("followError").textContent="人员列表加载失败，点搜索框可重试。";
    }
  }
  input.onfocus=load;
  load();
}

function parseBusy(busy) {
  followEl("parseStatus").classList.toggle("hidden",!busy);
  instruction.contentEditable=busy?"false":"plaintext-only";
  followEl("insertMention").disabled=busy;
  const speaker=followEl("draftSpeaker").querySelector("input[type=search]");
  if (speaker) speaker.disabled=busy;
}

function editFollow(task, action = null) {
  followEditor?.parseRequest?.abort();
  followEditor = {task, action, stage: action ? "send" : "draft"};
  hideMentions();
  parseBusy(false);
  followEl("followTitle").textContent = (action ? "确认发送 · " : "帮我盯一下 · ") + task.title;
  followEl("followGo").disabled=false;
  followEl("followGo").textContent = action ? (state.config.source_mode === "simulator" ? "确认模拟发送" : "确认发到飞书") : "解析安排";
  instruction.replaceChildren();
  followEl("followError").textContent = "";
  followEl("instructionLabel").classList.toggle("hidden", !!action);
  followEl("followBack").classList.add("hidden");
  followEl("followFields").innerHTML = action ? `<strong>${stepLabel[action.kind]} → ${esc(action.target_name)}</strong>
    ${action.evidence ? `<button class="btn-ghost" data-follow-evidence="${action.id}">查看结果来源 ↗</button>` : ""}
    <label>通知内容（附上任务、发起人和业务进度）<textarea class="input" rows="3" id="reviewNote">${esc(action.note)}</textarea></label>` : "";
  followEl("followModal").classList.remove("hidden");
  followEl("draftSpeaker").replaceChildren();
  if (!action) {
    showDraftSpeaker(followEditor);
    instruction.focus();
  }
}

function options(items, selected) {
  return items.map(p => `<option value="${esc(p.id)}" ${p.id === selected ? "selected" : ""}>${esc(p.name)}</option>`).join("");
}

function bindPersonSearch(field, role, people, selectedId, required) {
  const row = field.querySelector('[data-person="' + role + '"]');
  const input = row.querySelector('input[type=search]');
  const value = row.querySelector('input[type=hidden]');
  const list = row.querySelector('[role=listbox]');
  let matches = [], active = -1;
  const label = person => person.token?.includes("〔") ? person.name + " · " + person.id.slice(-6) : person.name;

  function choose(person) {
    value.value = person.id;
    input.value = label(person);
    input.setCustomValidity("");
    close();
  }
  function close() {
    list.hidden = true;
    input.setAttribute('aria-expanded','false');
    input.removeAttribute('aria-activedescendant');
    active = -1;
  }
  function filter() {
    const query = input.value.trim().toLowerCase();
    matches = people.filter(p=>label(p).toLowerCase().includes(query)).slice(0,10);
    list.innerHTML = matches.map((p,i)=>
      `<button type="button" tabindex="-1" role="option" id="${list.id}-${i}" data-index="${i}" aria-selected="false">${esc(label(p))}</button>`
    ).join("") || '<span>没有找到匹配的已同步人员</span>';
    list.hidden = false;
    active = -1;
    input.setAttribute('aria-expanded','true');
    input.removeAttribute('aria-activedescendant');
  }
  input.onfocus = () => { input.select(); filter(); };
  input.oninput = () => {
    const exact = people.filter(p=>label(p)===input.value.trim());
    value.value = exact.length===1 ? exact[0].id : "";
    input.setCustomValidity("");
    filter();
  };
  input.onblur = close;
  list.onmousedown = e=>e.preventDefault();
  list.onclick = e=>{
    const option=e.target.closest('button');
    if (option) choose(matches[Number(option.dataset.index)]);
  };
  input.onkeydown = e=>{
    if (e.isComposing || e.keyCode===229) return;
    if (e.key==="Escape") { close(); return; }
    if (!["ArrowUp","ArrowDown","Enter"].includes(e.key)) return;
    if (e.key==="Enter" && (list.hidden || !matches.length)) return;
    e.preventDefault();
    if (list.hidden) filter();
    if (!matches.length) return;
    if (e.key==="Enter") {
      if (active>=0 || matches.length===1) choose(matches[Math.max(0,active)]);
      return;
    }
    active=active<0?(e.key==="ArrowUp"?matches.length-1:0):(active+(e.key==="ArrowDown"?1:-1)+matches.length)%matches.length;
    [...list.children].forEach((el,i)=>el.setAttribute('aria-selected',String(i===active)));
    input.setAttribute('aria-activedescendant',list.children[active].id);
    list.children[active].scrollIntoView({block:'nearest'});
  };
  const selected=people.find(p=>p.id===selectedId);
  if (selected) choose(selected);
  input.required=required;
}

function personSearchMarkup(kind,role,title,placeholder) {
  const id = 'follow-'+kind+'-'+role;
  return `<div class="person-search" data-person="${role}">
    <label for="${id}">${title}</label>
    <input type="search" class="input" id="${id}" autocomplete="off" role="combobox" aria-autocomplete="list"
      aria-expanded="false" aria-controls="${id}-choices" placeholder="${placeholder}">
    <input type="hidden" class="${role}">
    <div role="listbox" id="${id}-choices" aria-label="${title}" hidden></div></div>`;
}

function localDate(ms) {
  if (!ms) return "";
  const d = new Date(ms);
  return new Date(ms - d.getTimezoneOffset()*60000).toISOString().slice(0,16);
}

function showFollowDraft(editor, res) {
  hideMentions();
  editor.stage = "enable";
  const chats = editor.task.bound_chats.map(c=>({id:c.chat_id,name:c.chat_name}));
  const instructions = instructionText();
  const mentioned = chats.filter(c=>instructions.includes(c.name));
  if (res.source && !chats.some(c=>c.id===res.source)) {
    const group = state.chats.find(c=>c.chat_id===res.source);
    if (group) chats.push({id:group.chat_id,name:group.chat_name});
  }
  const signal = res.steps.find(s=>s.kind==="signal");
  const source = res.source || (mentioned.length===1 ? mentioned[0].id : chats.length===1 ? chats[0].id : "");
  followEl("instructionLabel").classList.add("hidden");
  followEl("draftSpeaker").replaceChildren();
  followEl("followFields").innerHTML = `<label>观察哪个会话<select class="input" id="followSource"><option value="">选择来源会话</option>${options(chats,source)}</select></label>
    <label class="${res.semantic ? "hidden" : ""}">${signal ? "发言里要匹配的完整短句" : "本轮消息或报告中的任务名称"}<input class="input" id="followTopic"></label>
    <span class="field-hint">${res.semantic ? "按语义理解所选会话中的新消息和回复上下文，证据明确时执行。" : "当前为离线示例，按预设句式演示。"}</span>`;
  followEl("followTopic").value = signal?.phrase || editor.task.keywords?.[0] || editor.task.title;
  for (const s of res.steps) {
    const people = res.people;
    const field = document.createElement("section");
    field.className = "follow-step";
    field.dataset.kind = s.kind;
    field.dataset.requiresFile = String(s.requires_file === true);
    field.innerHTML = `<strong>${stepLabel[s.kind]}</strong>
      ${res.semantic ? '<label>需要确认的事实<input class="input condition" maxlength="240"></label>' : ""}
      ${personSearchMarkup(s.kind,"speaker","监听谁的发言",
        s.kind==="signal"?"输入发言人姓名搜索":"可选，留空则监听会话内的相关发言")}
      ${s.kind === "ask" ? '<label>到点仍未完成时<input class="input due" type="datetime-local"></label>' : ''}
      ${personSearchMarkup(s.kind,"target","收件人","输入收件人姓名搜索")}
      <label>执行方式<select class="input mode"><option value="review">提醒我，确认后发送</option><option value="auto">自动发送一次</option></select></label>
      <label>通知内容（附上任务、发起人和业务进度）<textarea class="input note" rows="2"></textarea></label>`;
    bindPersonSearch(field,"speaker",people,s.speaker,s.kind==="signal");
    bindPersonSearch(field,"target",people,s.target,true);
    if (res.semantic) field.querySelector(".condition").value=s.phrase;
    if (s.kind==="ask") field.querySelector(".due").value=localDate(s.due_ms);
    field.querySelector(".note").value=s.note;
    field.querySelector(".mode").value=s.mode;
    followEl("followFields").appendChild(field);
  }
  followEl("followGo").textContent="启用这些步骤";
  followEl("followBack").classList.remove("hidden");
}

document.addEventListener("click", async e => {
  const b = e.target.closest("button");
  if (!b) return;
  const task = state.tasks.find(t => t.task_id === b.dataset.newFollow);
  if (task) return editFollow(task);
  const a = state.followups.find(s=>[b.dataset.cancelFollow,b.dataset.modeFollow,b.dataset.reviewFollow,b.dataset.followEvidence,b.dataset.retryFollow].includes(s.id));
  if (!a) return;
  if (b.dataset.retryFollow) {
    b.disabled=true;
    try {
      const res=await api("/api/followups/retry",{method:"POST",body:JSON.stringify({id:a.id})});
      await bootstrap();
      toast(res.ok ? stepState[state.followups.find(s=>s.id===a.id)?.status] || "请查看发送状态" : res.error);
    } catch { toast("未取得重试结果，请刷新查看发送状态"); }
    finally { b.disabled=false; }
    return;
  }
  if (b.dataset.followEvidence) {
    followEl("followModal").classList.add("hidden");
    return openDrawer(a.source,a.evidence);
  }
  if (b.dataset.reviewFollow) return editFollow(state.tasks.find(t=>t.task_id===a.task_id), a);
  const mode=a.mode==="auto"?"review":"auto";
  if (b.dataset.modeFollow && mode==="auto" && !confirm(`条件满足后，自动向「${a.target_name}」发送一次？\n${a.note}`)) return;
  const res=await api("/api/followups/"+(b.dataset.modeFollow?"mode":"cancel"),{method:"POST",body:JSON.stringify({id:a.id,mode})});
  toast(res.ok ? "已更新" : res.error);
  await bootstrap();
});

followEl("followModal").querySelector("[data-close]").addEventListener("click",()=>followEditor?.parseRequest?.abort());
followEl("followBack").onclick=()=>{
  followEditor.stage="draft";
  followEl("followFields").replaceChildren();
  followEl("followError").textContent="";
  followEl("followBack").classList.add("hidden");
  followEl("followGo").textContent="解析安排";
  followEl("instructionLabel").classList.remove("hidden");
  showDraftSpeaker(followEditor);
  instruction.focus();
};

followEl("followGo").onclick=async e=>{
  const button=e.currentTarget, editor=followEditor;
  let timeout;
  button.disabled=true;
  followEl("followError").textContent="";
  try {
    const body={task_id:editor.task.task_id};
    if (editor.stage==="draft") {
      body.description=instructionText().trim();
      if (body.description.length<2) { instruction.focus(); throw new Error("请先写下跟进安排"); }
      const field=followEl("draftSpeaker");
      editor.speaker=field.querySelector(".speaker").value;
      if (!editor.speaker && field.querySelector("input[type=search]").value.trim()) {
        field.querySelector("input[type=search]").focus();
        throw new Error("请从搜索结果选中要监听的发言人");
      }
      body.default_speaker=editor.speaker;
      hideMentions();
      editor.parseRequest=new AbortController();
      timeout=setTimeout(()=>editor.parseRequest.abort(),45000);
      parseBusy(true);
      button.textContent="解析中…";
    }
    if (editor.stage==="enable") {
      body.source=followEl("followSource").value;
      body.topic=followEl("followTopic").value;
      body.steps=Array.from(followEl("followFields").querySelectorAll(".follow-step")).map(f=>{
        for (const row of f.querySelectorAll(".person-search")) {
          const input=row.querySelector("input[type=search]");
          if (!row.querySelector("input[type=hidden]").value && (input.required || input.value.trim())) {
            const msg=row.dataset.person==="speaker"?"请搜索并选中要监听的发言人":"请搜索并选中接收机器人私聊的同事";
            input.focus();
            throw new Error(msg);
          }
        }
        const target=f.querySelector(".target").value;
        return {kind:f.dataset.kind, condition:f.querySelector(".condition")?.value, speaker:f.querySelector(".speaker")?.value, mode:f.querySelector(".mode").value, target,
          due_ms:new Date(f.querySelector(".due")?.value || "").getTime() || 0, note:f.querySelector(".note").value,
          requires_file:f.dataset.requiresFile==="true"};
      });
    }
    if (editor.stage==="send") Object.assign(body,{id:editor.action.id,note:followEl("reviewNote").value});
    const res=await api("/api/followups/"+editor.stage,{method:"POST",body:JSON.stringify(body),signal:editor.parseRequest?.signal});
    if (editor !== followEditor || followEl("followModal").classList.contains("hidden")) return;
    if (editor.stage==="send" && res.status) {
      followEl("followModal").classList.add("hidden");
      await bootstrap();
      return toast(res.error || stepState[res.status]);
    }
    if (!res.ok) throw new Error(res.error);
    if (editor.stage==="draft") return showFollowDraft(editor,res);
    followEl("followModal").classList.add("hidden");
    await bootstrap();
    if (editor.stage==="enable") toast("已开始追踪");
    else toast(stepState[state.followups.find(a=>a.id===editor.action.id)?.status] || "请查看发送状态");
  } catch (err) {
    if (followEditor===editor) followEl("followError").textContent=err.name==="AbortError"?"解析超时，描述已保留，可以重新解析。":err.message;
  } finally {
    clearTimeout(timeout);
    editor.parseRequest=null;
    if (followEditor===editor) {
      parseBusy(false);
      if (editor.stage==="draft") button.textContent="解析安排";
      button.disabled=false;
    }
  }
};
