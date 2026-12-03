"""One-shot follow-up actions for watched tasks."""
import asyncio
import http.client
import json
import re
import tempfile
from pathlib import Path
import uuid
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from urllib.parse import urlsplit

from .db import now_ms
from .analyzer import AIAnalyzer
from .semantic_followup import judge, demo_model_config
from .feishu_adapter import find_lark_cli_bin, parse_feishu_content


SCHEMA = """
CREATE TABLE IF NOT EXISTS followups (
 id TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES watch_tasks(task_id) ON DELETE CASCADE,
 kind TEXT NOT NULL, mode TEXT NOT NULL, environment TEXT NOT NULL,
 source TEXT NOT NULL, topic TEXT NOT NULL, target TEXT NOT NULL, target_name TEXT NOT NULL,
 note TEXT NOT NULL, start_ms INTEGER NOT NULL, due_ms INTEGER NOT NULL,
 status TEXT NOT NULL DEFAULT 'waiting', evidence TEXT NOT NULL DEFAULT '',
 forwarded INTEGER NOT NULL DEFAULT 0, error TEXT NOT NULL DEFAULT ''
);
CREATE UNIQUE INDEX IF NOT EXISTS one_active_step ON followups(task_id,kind)
 WHERE status IN ('waiting','review','sending');
"""
TZ = ZoneInfo('Asia/Shanghai')
AVAILABILITY_ERROR = "Bot has NO availability to this user."
AVAILABILITY_HINT = "机器人暂时不能私聊此人，请由企业管理员核对应用的可用成员和禁用成员。"


class RecipientUnavailable(ValueError):
    pass


ASK = re.compile(r'询问|催|跟进|问.{0,8}(?:进展|进度|情况)|提醒我')
HANDOFF = re.compile(r'转发|转给|转交|发给|交给|交由|递给|联系|通知.{0,12}分析|发送.{0,10}(?:同事|报告|结果)')
DONE = re.compile(r'(?:测试|验证|验收|回归|压测|联调)(?:工作)?(?:已(?:经)?)?(?:全部)?(?:完成|结束|通过|完毕|完了)|(?:已完成|已结束).{0,10}(?:测试|验证)|测完了')
UNCERTAIN = re.compile(r'[?？]|是否|如果|假如|预计|计划|希望|还没|尚未|未完成|没完成|没有完成|未结束|待完成|完成后|完成时|完成前|完成了吗|完成了没|能否|能不能|怎么|草案|请发|请将|麻烦发|需要提供|模板|请提供|能发|记得发|还没|尚无|完成测试后|通过后|没测完|未测完|初步|中间结果|部分结果|阶段性|草稿|样例|示例|模拟数据|初版|非最终')
RESULT = re.compile(r'(?:测试|验证|回归|压测|验收)?(?:结果|结论)\s*[:：]\s*\S|(?:用例|测试)\s*\d+\s*(?:项|条|个)?.{0,15}(?:通过|失败)|(?:报告|结果).{0,12}https?://')
FILE = re.compile(r'\.(?:pdf|xlsx?|csv|docx?|zip|json|txt)(?:\s|$|\])', re.I)


# Match the two sides separately so the outgoing message stays verbatim.
SIGNAL = re.compile(
    r'(?:当|如果|一旦)?\s*(?P<speaker>.+?)\s*(?:说|表示|回复|发消息说|发来消息说)\s*[：:]?\s*'
    r'(?P<phrase>.+?)\s*[，,；;。]?\s*(?:就|则|便|然后)\s*(?P<mode>自动|提醒我确认后|确认后)?\s*'
    r'(?:发(?:送)?消息给|发给|通知|私聊)\s*(?P<target>.+?)\s*[，,]?\s*(?:说|告诉他|告诉她|内容为|[：:])\s*'
    r'(?P<note>.+)', re.S)


def mention_options(items):
    """Keep names readable and distinguish people or chats with the same name."""
    names = {}
    for item in items:
        names[item['name']] = names.get(item['name'], 0) + 1
    return [{**item, 'token': '@' + item['name'] +
             ('〔' + item['id'] + '〕' if names[item['name']] > 1 else '')} for item in items]


def named_person(text, people):
    name = text.strip()
    matched = [p['id'] for p in people if name == p.get('token') or name.lstrip('@') == p['name']]
    return matched[0] if len(matched) == 1 else ''


def phrase_matches(text, phrase):
    # A complete affirmative clause, not a substring in a question or a hypothetical.
    if re.search(r'[？?]|(?:吗|么)[。！!\s]*$', text):
        return False
    normalize = lambda value: re.sub(r'\s+', '', value).strip('。.!！')
    expected = normalize(phrase)
    clauses = re.split(r'[，,。！!；;\n]', text)
    return bool(expected) and any(normalize(c) in (expected, '已经' + expected, '已' + expected) for c in clauses)


def draft(description, title, people):
    text = description.strip()
    if not 2 <= len(text) <= 1000:
        raise ValueError('请输入一句跟进安排')
    signal = SIGNAL.fullmatch(text)
    if signal:
        phrase = signal['phrase'].strip().strip('“”「」"').strip()
        note = signal['note'].strip().strip('“”「」"').strip()
        return [dict(kind='signal', mode='review' if '确认' in (signal['mode'] or '') else 'auto',
                     speaker=named_person(signal['speaker'],people), speaker_name=signal['speaker'].strip(),
                     phrase=phrase, target=named_person(signal['target'],people),
                     target_hint=signal['target'].strip(), note=note, due_ms=0)]
    kinds = []
    if ASK.search(text):
        kinds.append('ask')
    if HANDOFF.search(text):
        kinds.append('forward')
    if not kinds:
        raise ValueError('请说明到点询问、结果转交，或写「谁说了什么，就发消息给谁说什么」')
    due = 0
    clock = re.search(r'(凌晨|上午|中午|下午|傍晚|晚上)?\s*([零一二两三四五六七八九十\d]{1,3})\s*(?:[:：点时])\s*(半|\d{1,2})?', text)
    if clock and 'ask' in kinds:
        h = clock[2].replace('两','二')
        nums = '零一二三四五六七八九'
        if h.isdecimal():
            hour = int(h)
        elif '十' in h:
            tens, ones = h.split('十', 1)
            hour = (nums.find(tens) if tens else 1)*10 + (nums.find(ones) if ones else 0)
        else:
            hour = nums.find(h)
        minute = 30 if clock[3] == '半' else int(clock[3] or 0)
        if clock[1] in ('下午','傍晚','晚上','中午') and hour < 12:
            hour += 12
        if 0 <= hour <= 23 and 0 <= minute <= 59:
            day = datetime.now(TZ) + timedelta(days=2 if '后天' in text else int('明天' in text))
            # Leave other calendar expressions for explicit selection in the preview.
            if not re.search(r'周|星期|礼拜|下月|\d+[月日号]|\d{4}-', text):
                due = int(day.replace(hour=hour,minute=minute,second=0,microsecond=0).timestamp()*1000)
    choices = []
    for kind in kinds:
        note = (f'想确认一下「{title}」目前的进展，还有哪些事项待完成？' if kind == 'ask'
                else f'这是「{title}」的结果，请根据这份材料进行下一步分析。')
        part = re.split(r'[。；;，,\n]', text)
        clause = next((s for s in part if (ASK if kind == 'ask' else HANDOFF).search(s)), '')
        if kind == 'forward':
            requested = re.search(r'(?:提醒他|提醒她|请他|请她|让他|让她|让对方|请对方)\s*(.{2,120}?)(?:[。；;]|$)',text)
            if requested:
                note = f'这是「{title}」的结果，请{requested[1].rstrip("。！")}。'
        selected = [p for p in people if p.get('token') and p['token'] in clause]
        names = selected or [p for p in people if p['name'] in clause and p['id'].startswith('ou_')]
        choices.append(dict(kind=kind, mode='review' if re.search(r'提醒我|我确认|我同意|先确认', clause) else 'auto',
                            due_ms=due if kind == 'ask' else 0, note=note,
                            requires_file=kind=='forward' and bool(re.search(r'文件|附件|报告|设计稿|安装包|压缩包|表格', text)),
                            target=names[0]['id'] if len(names)==1 else ''))
    return choices


def evidence_type(message, topic, linked=False, requires_file=False):
    text = message['clean_text']
    if (not linked and topic.casefold() not in text.casefold()) or UNCERTAIN.search(text):
        return ''
    if requires_file:
        return 'result' if text.startswith('[文件]') else ''
    if (text.startswith('[文件]') and FILE.search(text) and re.search(r'结果|报告|结论', text)) or RESULT.search(text):
        if not re.search(r'稍后|待补|待定|暂无|还没有|尚未|未出|稍等|稍晚|晚点', text):
            return 'result'
    return 'done' if DONE.search(text) else ''


class Followups:
    def __init__(self, db, adapter):
        self.db = db
        self.adapter = adapter
        self.demo_model = demo_model_config()
        self.analyzer = AIAnalyzer((lambda: self.demo_model) if self.demo_model else db.get_config)
        self.semantic_lock = asyncio.Lock()
        with db._lock:
            db._conn.executescript(SCHEMA)
            cols = {r["name"] for r in db._conn.execute("PRAGMA table_info(followups)")}
            for name, declaration in (("semantic","INTEGER DEFAULT 0"),("judged_seq","INTEGER DEFAULT 0"),
                                      ("retry_ms","INTEGER DEFAULT 0"),("reason","TEXT DEFAULT ''"),
                                      ("requester_name","TEXT NOT NULL DEFAULT ''"),("task_detail","TEXT NOT NULL DEFAULT ''"),
                                      ("file_delivery","TEXT NOT NULL DEFAULT 'attachment'"),("shared_url","TEXT NOT NULL DEFAULT ''")):
                if name not in cols:
                    db._exec(f"ALTER TABLE followups ADD COLUMN {name} {declaration}")
            if "requires_file" not in cols:
                with db._conn:
                    db._conn.execute("BEGIN")
                    db._conn.execute("ALTER TABLE followups ADD COLUMN requires_file INTEGER NOT NULL DEFAULT 0")
                    db._conn.execute("UPDATE followups SET requires_file=1 WHERE kind='forward' AND file_delivery='private_drive'")
                    db._conn.execute("""UPDATE followups SET file_delivery='private_drive' WHERE kind='forward'
                                        AND forwarded=0 AND status IN ('waiting','review','unavailable')""")
            if "speaker" not in cols:
                db._exec("ALTER TABLE followups ADD COLUMN speaker TEXT NOT NULL DEFAULT ''")
            if "delivery" not in cols:
                with db._conn:
                    db._conn.execute("ALTER TABLE followups ADD COLUMN delivery TEXT DEFAULT 'legacy'")
                    db._conn.execute("""UPDATE followups SET status='cancelled',error='发送身份已更新，可重新安排机器人私聊'
                                     WHERE status IN ('waiting','review')""")
        db._exec("UPDATE followups SET status='check',error='发送中断，请到飞书核对送达情况' WHERE status='sending'")
        # Older versions kept explicit Feishu rejections alongside uncertain deliveries.
        db._exec("""UPDATE followups SET status='unavailable',error=?
                    WHERE status='check' AND delivery='bot_dm' AND error=?
                    AND NOT EXISTS (SELECT 1 FROM followups newer WHERE newer.task_id=followups.task_id
                      AND newer.kind=followups.kind AND newer.start_ms>followups.start_ms)""",
                 (AVAILABILITY_HINT, AVAILABILITY_ERROR))

    def list(self):
        rows = self.db._query('SELECT * FROM followups ORDER BY start_ms DESC, kind')
        if any(row['speaker'] for row in rows):
            names = {p['id']:p['name'] for p in self.recipients()}
            for row in rows:
                row['speaker_name'] = names.get(row['speaker'], '')
        return rows

    def recipients(self):
        options = {}
        known = self.db._query("""SELECT sender_open_id, MAX(sender_name) AS name FROM messages_store
                                  WHERE sender_open_id LIKE 'ou_%' GROUP BY sender_open_id""")
        options.update({r['sender_open_id']:r['name'] for r in known if r['name'] not in ('群成员','对方','我') and r['sender_open_id']!='ou_unknown'})
        options.update({k:v for k,v in self.adapter._user_dir.items() if k.startswith('ou_') and v})
        return [dict(id=k,name=v) for k,v in sorted(options.items(),key=lambda p:p[1])]

    def save(self, task_id, body, *, semantic=False):
        bound = self.db._query('SELECT chat_id FROM task_chat_bindings WHERE task_id=?',(task_id,))
        source = body.get('source','')
        groups = {c['chat_id'] for c in self.db.list_chats() if c['chat_mode'] in ('group','topic')}
        if not bound or source not in groups | {r['chat_id'] for r in bound}:
            raise ValueError('请选择已同步的来源会话')
        topic = str(body.get('topic','')).strip()
        if not semantic and not 2 <= len(topic) <= 100:
            raise ValueError('请填写可在本轮消息中识别的任务名称（至少两个字）')
        targets = {p['id']:p['name'] for p in self.recipients()}
        steps = body.get('steps') or []
        if not 1 <= len(steps) <= 2 or len({s.get('kind') for s in steps}) != len(steps):
            raise ValueError('请检查推进步骤')
        stamp = now_ms()
        env = self.db.get_config()['source_mode']
        requester = self.adapter.get_self_identity()[1] if env == 'lark_cli' else '演示用户'
        rows = []
        for s in steps:
            kind, mode, target = s.get('kind'), s.get('mode'), s.get('target')
            if kind not in ('ask','forward','signal') or mode not in ('review','auto'):
                raise ValueError('请选择触发条件和发送方式')
            name = targets.get(target) if isinstance(target,str) and target.startswith('ou_') else None
            if not name:
                raise ValueError('请选择机器人要私聊的同事')
            due = int(s.get('due_ms') or 0)
            note = str(s.get('note','')).strip()
            if kind=='ask' and due <= stamp:
                raise ValueError('请选择未来的询问时间')
            if not 1 <= len(note) <= 1500:
                raise ValueError('请填写要发送的消息（最多 1500 字）')
            speaker = s.get('speaker') or ''
            if (speaker or kind=='signal') and speaker not in targets:
                raise ValueError('请在「监听谁的发言」中搜索并选中发言人')
            condition = s.get('condition') if semantic else topic
            if not isinstance(condition,str) or not 2 <= len(condition.strip()) <= 240:
                raise ValueError('请预览并核对这一步的业务条件后再启用')
            # The old private_drive setting also meant to wait for an actual file.
            requires_file = s.get('requires_file') is True or s.get('file_delivery')=='private_drive'
            rows.append((uuid.uuid4().hex,task_id,kind,mode,env,source,condition.strip(),target,name,note,stamp,due,speaker,int(semantic),requester,
                         'private_drive' if kind=='forward' else '', int(kind=='forward' and requires_file)))
        with self.db._lock, self.db._conn:
            self.db._conn.executemany("""UPDATE followups SET status='cancelled' WHERE task_id=? AND kind=?
                                      AND environment=? AND status='unavailable'""",
                                      [(task_id,s['kind'],env) for s in steps])
            self.db._conn.executemany("""INSERT INTO followups(id,task_id,kind,mode,environment,source,topic,target,target_name,note,start_ms,due_ms,speaker,semantic,requester_name,file_delivery,requires_file,delivery)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'bot_dm')""",rows)

    async def tick(self):
        changed = False
        env = self.db.get_config()['source_mode']
        actions = self.db._query("SELECT * FROM followups WHERE semantic=0 AND environment=? AND status IN ('waiting','review')",(env,))
        for item in actions:
            a = self.db._query_one("SELECT * FROM followups WHERE id=? AND status IN ('waiting','review')",(item["id"],))
            if not a:
                continue
            # A reviewable deadline reminder can still be superseded by completion.
            if a['status']=='review' and a['kind'] in ('forward','signal'):
                continue
            messages = self.db._query("""SELECT clean_text,message_id,parent_id,sender_open_id FROM messages_store
                WHERE chat_id=? AND create_time_ms>=? ORDER BY create_time_ms DESC,message_id""",(a['source'],a['start_ms']))
            if a['kind']=='signal':
                match = next((m for m in messages if m['sender_open_id']==a['speaker']
                              and phrase_matches(m['clean_text'], a['topic'])), None)
            else:
                anchors = {m['message_id'] for m in messages if a['topic'].casefold() in m['clean_text'].casefold()}
                match = next((m for m in messages if (not a['speaker'] or m['sender_open_id']==a['speaker'])
                              and evidence_type(m,a['topic'],m['parent_id'] in anchors,a['requires_file']) in
                              (('done','result') if a['kind']=='ask' else ('result',))),None)
            if a['kind']=='ask' and match:
                status = 'skipped'
            elif a['kind'] in ('forward','signal') and match:
                status = 'review'
            elif a['kind']=='ask' and a['status']=='waiting' and now_ms()>=a['due_ms']:
                if env=='lark_cli' and self.adapter.synced_through.get(a['source'],0)<a['due_ms']:
                    continue
                status = 'review'
            else:
                continue
            updated = self.db._exec('UPDATE followups SET status=?,evidence=? WHERE id=? AND status=?',
                                    (status,match['message_id'] if match else '',a['id'],a['status']))
            if updated:
                changed = True
                if status=='review' and a['mode']=='auto':
                    await self.send(a['id'])
        return changed

    def conversation_sample(self, row):
        # Only the selected speaker can trigger a signal. Nearby speakers give context.
        fields = "clean_text,sender_open_id,message_id,parent_id,root_id,thread_id,create_time_ms"
        params = [row['source'], row['start_ms'], row['judged_seq']]
        speaker_filter = ""
        if row['speaker']:
            speaker_filter = " AND sender_open_id=?"
            params.append(row['speaker'])
        messages = self.db._query(f"""SELECT rowid AS seq,{fields} FROM messages_store
            WHERE chat_id=? AND create_time_ms>=? AND rowid>? {speaker_filter}
            ORDER BY rowid LIMIT 8""",tuple(params))
        people = {}
        def contextual(msg):
            who = people.setdefault(msg['sender_open_id'], f"发言人{len(people)+1}")
            if row["speaker"] and msg["sender_open_id"]==row["speaker"]:
                who = "指定确认人"
            return {"who":who,"text":msg['clean_text'][:2000]}
        samples = []
        for index,m in enumerate(messages):
            direct = self.db._query_one(f"SELECT {fields} FROM messages_store WHERE chat_id=? AND message_id=?",
                                        (row['source'],m['parent_id'])) if m['parent_id'] else None
            root = m['root_id'] or m['thread_id'] or ''
            nearby = self.db._query(f"""SELECT {fields} FROM messages_store WHERE chat_id=?
                AND create_time_ms BETWEEN ? AND ? AND (create_time_ms<? OR rowid<?)
                AND (COALESCE(NULLIF(root_id,''),thread_id,'')=? OR message_id=?)
                ORDER BY create_time_ms DESC,rowid DESC LIMIT 5""",
                (row['source'],m['create_time_ms']-30*60*1000,m['create_time_ms'],m['create_time_ms'],m['seq'],root,root))
            # Root context also survives a long gap before a threaded reply.
            if root and not direct and root != m['message_id']:
                root_msg = self.db._query_one(f"SELECT {fields} FROM messages_store WHERE chat_id=? AND message_id=?",
                                              (row['source'],root))
            else:
                root_msg = None
            samples.append(dict(candidate=index, **contextual(m), direct_reply=contextual(direct) if direct else None,
                                thread_root=contextual(root_msg) if root_msg else None,
                                nearby=[contextual(x) for x in reversed(nearby) if not direct or x['message_id']!=direct['message_id']]))
        tail_seq = messages[-1]['seq'] if messages else row['judged_seq']
        if messages:
            later = self.db._query(f"""SELECT rowid AS seq,{fields} FROM messages_store
                WHERE chat_id=? AND rowid>? AND create_time_ms>=? ORDER BY rowid DESC LIMIT 5""",
                (row['source'],tail_seq,row['start_ms']))
            if later:
                tail_seq = later[0]['seq']
                samples[-1]['later_context'] = [contextual(m) for m in reversed(later)]
        return messages,samples,tail_seq

    async def tick_semantic(self):
        if self.semantic_lock.locked():
            return False
        async with self.semantic_lock:
            changed = False
            env = self.db.get_config()['source_mode']
            rows = self.db._query("""SELECT f.*, t.title AS task_title FROM followups f JOIN watch_tasks t USING(task_id)
                WHERE semantic=1 AND environment=?
                AND (f.status='waiting' OR (kind='ask' AND f.status='review')) AND retry_ms<=?""",(env,now_ms()))
            for row in rows:
                messages,samples,tail_seq = self.conversation_sample(row)
                status, reason, evidence = row['status'], row['reason'], ''
                detail = row['task_detail']
                cursor = row['judged_seq']
                if messages:
                    verdict = await asyncio.to_thread(judge,self.analyzer,row,samples)
                    if verdict is None:
                        warning = '语义判断暂不可用，保留消息稍后重试'
                        self.db._exec("UPDATE followups SET reason=?,retry_ms=? WHERE id=? AND status=?",
                                      (warning,now_ms()+60000,row['id'],status))
                        changed |= reason != warning
                        continue
                    index, reason, matched_detail = verdict
                    if matched_detail or index is not None:
                        detail = matched_detail
                    cursor = messages[-1]['seq']
                    if index is not None:
                        # A correction may arrive while the model is evaluating an affirmation.
                        if self.db._query_one("""SELECT 1 FROM messages_store WHERE chat_id=? AND rowid>?
                                              AND create_time_ms>=? LIMIT 1""",(row['source'],tail_seq,row['start_ms'])):
                            continue
                        evidence = messages[index]['message_id']
                        status = 'skipped' if row['kind']=='ask' else 'review'
                # Drain unjudged candidates before a time-based enquiry.
                if not evidence and len(messages)<8 and row['kind']=='ask' and now_ms()>=row['due_ms']:
                    if env!='lark_cli' or self.adapter.synced_through.get(row['source'],0)>=row['due_ms']:
                        status='review'
                if not messages and status==row['status']:
                    continue
                updated = self.db._exec("""UPDATE followups SET status=?,reason=?,evidence=?,task_detail=?,judged_seq=?,retry_ms=0
                    WHERE id=? AND status=? AND judged_seq=?""",
                    (status,reason,evidence,detail,cursor,row['id'],row['status'],row['judged_seq']))
                if updated:
                    changed |= status!=row['status'] or reason!=row['reason']
                    current = self.db._query_one("SELECT mode FROM followups WHERE id=?",(row['id'],))
                    if current and current['mode']=='auto' and status=='review' and row['status']=='waiting':
                        await self.send(row['id'])
            return changed

    async def resume_available_notifications(self):
        if self.db.get_config()['source_mode']!='lark_cli' or not self.adapter.app_id:
            return False
        # Only auto-resume the already triggered notification. Deadline enquiries may have become stale.
        rows = self.db._query("""SELECT id,target FROM followups WHERE status='unavailable'
                              AND environment='lark_cli' AND kind='signal' AND mode='auto' AND retry_ms<=?
                              ORDER BY retry_ms LIMIT 100""",(now_ms(),))
        if not rows:
            return False
        with self.db._lock, self.db._conn:
            self.db._conn.executemany("UPDATE followups SET retry_ms=? WHERE id=? AND status='unavailable'",
                                      [(now_ms()+60000,r['id']) for r in rows])
        path = '/open-apis/application/v6/applications/'+self.adapter.app_id+'/visibility/check_white_black_list'
        try:
            data = await self.command(['api','POST',path,'--params','{"user_id_type":"open_id"}','--data',
                                       json.dumps({'user_ids':sorted({r['target'] for r in rows})})],identity='bot')
        except (ValueError,OSError,asyncio.TimeoutError):
            return False
        available = {u['user_id'] for u in data.get('user_visibility_list',[])
                     if u.get('in_white_list') is True and u.get('in_black_list') is False}
        changed = False
        for r in rows:
            if r['target'] in available:
                try:
                    await self.send(r['id'],retry=True)
                    changed = True
                except ValueError:
                    pass  # Cancelled or claimed manually while the availability query was in flight.
        return changed

    async def send(self, action_id, note=None, *, retry=False):
        env = self.db.get_config()['source_mode']
        expected = 'unavailable' if retry else 'review'
        a = self.db._query_one("SELECT * FROM followups WHERE id=? AND status=? AND environment=?",(action_id,expected,env))
        if not a:
            raise ValueError('此步骤已处理或已取消')
        if note is not None:
            if not isinstance(note,str) or not 1<=len(note.strip())<=1500:
                raise ValueError('请填写发送内容')
            a['note'] = note.strip()
        if not self.db._exec("UPDATE followups SET status='sending',error='',note=? WHERE id=? AND status=?",(a['note'],action_id,expected)):
            raise ValueError('此步骤已处理')
        try:
            if a['delivery'] != 'bot_dm' or not a['target'].startswith('ou_'):
                raise ValueError('旧安排需重新选择私聊收件人')
            if env=='simulator':
                self.db._exec("UPDATE followups SET status='simulated' WHERE id=?",(action_id,))
                return
            if env!='lark_cli':
                raise ValueError('未知的发送环境')
            if a['kind']=='signal' and await asyncio.to_thread(self.submit_configured_workflow,a):
                return
            card = self.notification_fields(a)
            text = card['title'] + '\n' + card['content']
            if a['kind']=='forward' and not a['forwarded']:
                result = await self.delivery_material(a)
                if result['type'] == 'file':
                    a['shared_url'] = await self.send_report_file(a, result)
                    self.db._exec('UPDATE followups SET forwarded=1,shared_url=? WHERE id=?',(a['shared_url'],action_id))
                else:
                    if a['requires_file']:
                        raise ValueError('这条安排只交接云盘文件，来源消息没有文件附件')
                    text = f"{text}\n\n{result['text']}"
            if a['shared_url']:
                text += '\n查看文件：' + a['shared_url']
            await self.bot_dm(a,text)
            self.db._exec("UPDATE followups SET status='sent' WHERE id=?",(action_id,))
        except RecipientUnavailable:
            self.db._exec("UPDATE followups SET status='unavailable',error=?,retry_ms=? WHERE id=?",
                          (AVAILABILITY_HINT,now_ms()+60000,action_id))
        except (ValueError,OSError,asyncio.TimeoutError) as e:
            self.db._exec("UPDATE followups SET status='check',error=? WHERE id=?",
                          (str(e) or '响应超时，请核对飞书会话',action_id))

    def notification_fields(self, action):
        task = self.db._query_one('SELECT title FROM watch_tasks WHERE task_id=?', (action['task_id'],))
        title = '【任务提醒】' + (task['title'] if task else '任务跟进')
        requester = action['requester_name'] or '未记录'
        # Older or manually edited conditions can include the upstream person's name.
        names = {p['name'] for p in self.recipients() if p['name']}
        if action['evidence']:
            author = self.db._query_one('SELECT sender_name FROM messages_store WHERE chat_id=? AND message_id=?',
                                        (action['source'],action['evidence']))
            if author and author['sender_name']:
                names.add(author['sender_name'])
        def anonymous(value):
            return value if value and not any(name in value for name in names) and not re.search(r'[@＠]|(?:ou|on|oc)_\w+',value) else ''
        condition = action['topic'].strip()
        for name in sorted(names, key=len, reverse=True):
            if condition.startswith(name):
                condition = re.sub(r'^(?:已经|已)?(?:表示|确认|回复|说|同步)?[：:，,\s]*',
                                   '', condition[len(name):]).strip('「」“”')
                break
        topic = anonymous(condition)
        detail = anonymous(action['task_detail'])
        if action['kind'] == 'ask':
            due = datetime.fromtimestamp(action['due_ms'] / 1000, TZ).strftime('%m月%d日 %H:%M')
            reason = f"截至{due}，尚未收到「{topic}」的确认。" if topic else f"截至{due}，尚未收到完成确认。"
        elif action['kind'] == 'forward':
            reason = f"已收到与「{topic}」相关的结果。" if topic else "已收到任务结果。"
        else:
            reason = f"{topic.rstrip('。！!')}。" if topic else "该环节已达到约定进度。"
        lines = [f"提醒发起人：{requester}"]
        if detail and detail not in title:
            lines.append(f"具体事项：{detail}")
        lines.extend([f"当前进度：{reason}", f"通知内容：{action['note']}"])
        content = '\n'.join(lines)
        return {'title': title, 'content': content}

    def submit_configured_workflow(self, action):
        # The Feishu node fixes the recipient and renders only the matched rule's content.
        path = Path(self.db.db_path).parent / 'notification_workflow.json'
        try:
            with path.open(encoding='utf-8') as f:
                config = json.load(f)
        except FileNotFoundError:
            return False
        if any(action[key] != config.get(key) for key in ('task_id','source','speaker','target','note','mode')):
            return False
        url = urlsplit(config.get('url',''))
        token = config.get('token','')
        if (url.scheme!='https' or not url.hostname or url.netloc!=url.hostname
                or not url.hostname.endswith('.feishu.cn') or not url.path.startswith('/base/automation/webhook/')
                or url.fragment or not token):
            raise ValueError('请检查本机飞书工作流配置')
        body = json.dumps(self.notification_fields(action),ensure_ascii=False).encode('utf-8')
        self.db._exec("UPDATE followups SET delivery='base_workflow' WHERE id=? AND status='sending'",(action['id'],))
        conn = http.client.HTTPSConnection(url.hostname,timeout=15)
        try:
            conn.request('POST',url.path + ('?'+url.query if url.query else ''),body=body,
                         headers={'Authorization':'Bearer '+token, 'Content-Type':'application/json'})
            response = conn.getresponse()
            result = json.loads(response.read(8192)) if response.status==200 else {}
            if not isinstance(result,dict) or result.get('code')!=0:
                raise ValueError('未取得工作流受理回执，请核对飞书运行日志')
        except (OSError,http.client.HTTPException,ValueError):
            raise ValueError('未取得工作流受理回执，请核对飞书运行日志') from None
        finally:
            conn.close()
        # A webhook acknowledgement precedes the actual message node's result.
        self.db._exec("UPDATE followups SET status='workflow_submitted' WHERE id=? AND status='sending'",(action['id'],))
        return True

    async def delivery_material(self, a):
        # Read current source policy and message using the existing user's read access.
        chat = await self.command(['im','chats','get','--chat-id',a['source']], identity='user')
        policy = chat.get('restricted_mode_setting') or {}
        if policy.get('status') is not False or policy.get('message_has_permission_setting') != 'all_members':
            raise ValueError('来源会话限制转发或无法核实分享设置；结果保留在本地')
        payload = await self.command(['api','GET','/open-apis/im/v1/messages/'+a['evidence']], identity='user')
        msg = next((m for m in payload.get('items',[]) if m.get('message_id') == a['evidence']
                    and m.get('chat_id') == a['source']), None)
        if not msg or msg.get('deleted') or msg.get('updated'):
            raise ValueError('来源消息已更改或不可读，已停止交接')
        kind = msg.get('msg_type')
        content = (msg.get('body') or {}).get('content') or '{}'
        body = json.loads(content) if isinstance(content,str) else content
        if kind == 'file':
            if policy.get('download_has_permission_setting') != 'all_members' or not body.get('file_key'):
                raise ValueError('来源文件限制下载或不可用')
            return {'type':'file','key':body['file_key'],'name':body.get('file_name') or '测试报告'}
        if kind not in ('text','post'):
            raise ValueError('这类消息暂不支持机器人交接')
        text = parse_feishu_content(kind,body)
        if kind == 'post':
            # Preserve report URLs in rich-text links.
            post = body.get('zh_cn') or body.get('en_us') or body
            for row in post.get('content',[]):
                for item in row:
                    link = item.get('href','')
                    if item.get('tag')=='a' and link.startswith(('https://','http://')) and link not in text:
                        text += '\n' + link
        if not text.strip():
            raise ValueError('来源消息缺少可交接的正文')
        return {'type':'text','text':text}

    async def bot_dm(self, action, text):
        res = await self.command(['im','+messages-send','--user-id',action['target'],'--text',text,
                                  '--idempotency-key',action['id']+'-note'],identity='bot')
        if not res.get('message_id'):
            raise ValueError('尚未取得飞书私聊回执，请核对送达情况')

    async def send_report_file(self, a, material):
        with tempfile.TemporaryDirectory(prefix='wma-report-') as folder:
            name = Path(material['name']).name
            if not name or name in ('.','..') or any(ord(c)<32 for c in name):
                name = '测试报告'
            filename = './'+name
            await self.command(['im','+messages-resources-download','--message-id',a['evidence'],
                                '--type','file','--file-key',material['key'],'--output',filename],identity='user',cwd=folder)
            if not (Path(folder)/name).is_file():
                raise ValueError('飞书未返回报告文件')
            return await self.share_private_file(a, folder, filename)

    async def share_private_file(self, action, folder, filename):
        # Establish private settings on a new, harmless file before uploading any report bytes.
        with tempfile.TemporaryDirectory(prefix='wma-drive-') as staging:
            placeholder = '任务交接' + Path(filename).suffix
            Path(staging, placeholder).write_text('正在准备文件', encoding='utf-8')
            created = await self.command(['drive','+upload','--file','./'+placeholder],identity='user',cwd=staging)
        token = created.get('file_token')
        if not token:
            raise ValueError('未取得新建云盘文件的标识，已停止分享')
        resource = ['--type','file','--token',token]
        settings = {'link_share_entity':'closed','share_entity':'only_full_access','security_entity':'anyone_can_view'}
        await self.command(['drive','permission.public','patch',*resource,'--data',json.dumps(settings),'--yes'],identity='user')
        checked = await self.command(['drive','permission.public','get',*resource],identity='user')
        public = checked.get('permission_public') or {}
        if any(public.get(k)!=v for k,v in settings.items()):
            raise ValueError('未能确认文件仅指定协作者可访问且阅读者可下载，已停止上传报告')
        uploaded = await self.command(['drive','+upload','--file',filename,'--file-token',token],identity='user',cwd=folder)
        if uploaded.get('file_token') != token:
            raise ValueError('未能核对上传内容的云盘文件标识，已停止分享')
        query = {'request_docs':[{'doc_token':token,'doc_type':'file'}],'with_url':True}
        metadata = await self.command(['drive','metas','batch_query','--data',json.dumps(query)],identity='user')
        url = next((m.get('url') for m in metadata.get('metas',[]) if m.get('doc_token')==token), '')
        if not url or urlsplit(url).scheme!='https':
            raise ValueError('未取得该文件的飞书链接，已停止分享')
        if action['target'] != self.adapter.get_self_identity()[0]:
            member = {'member_id':action['target'],'member_type':'openid','perm':'view','type':'user'}
            granted = await self.command(['drive','permission.members','create',*resource,'--data',json.dumps(member),
                                          '--need-notification','--yes'],identity='user')
            actual = granted.get('member') or {}
            if actual.get('member_id')!=action['target'] or actual.get('member_type')!='openid' or actual.get('perm')!='view':
                raise ValueError('未取得指定收件人的只读权限回执，请核对云盘分享记录')
        return url

    @staticmethod
    async def command(args, *, identity, cwd=None):
        binary = find_lark_cli_bin()
        if not binary:
            raise ValueError('当前机器找不到 lark-cli')
        p = await asyncio.create_subprocess_exec(binary,*args,'--as',identity,'--format','json',cwd=cwd,
            stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.PIPE)
        try:
            out, err = await asyncio.wait_for(p.communicate(),120 if cwd else 35)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            if p.returncode is None:
                p.kill()
            await p.wait()
            raise
        if p.returncode:
            try:
                error = json.loads(err or out).get('error',{})
                reason = error.get('message','')
            except (ValueError,AttributeError):
                error, reason = {}, ''
            if identity=='bot' and args[:2]==['im','+messages-send'] and (
                    str(error.get('code'))=='230013' or reason==AVAILABILITY_ERROR):
                raise RecipientUnavailable(AVAILABILITY_HINT)
            if 'missing required scope' in reason or 'missing_scope' in str(err):
                raise ValueError('现有权限不足，本次停止；请在本地查看此任务')
            raise ValueError(reason[:160] or '飞书未确认操作，请核对会话')
        res = json.loads(out)
        if res.get('ok') is False:
            raise ValueError('飞书未确认操作')
        return res.get('data') or res
