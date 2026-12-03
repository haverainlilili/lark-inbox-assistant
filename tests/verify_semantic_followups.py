"""Check evidence, scope, retry and one-shot delivery with an isolated simulator."""
import asyncio
import json
import os
import sys
import tempfile
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from backend.db import Database, now_ms
from backend.feishu_adapter import FeishuAdapter
from backend.followup import Followups, mention_options
from backend.semantic_followup import judge, make_plan


async def verify(folder):
    cfg = Path(folder,'config.json')
    cfg.write_text('{"feishu":{"source_mode":"simulator"}}')
    with patch.dict(os.environ,WMA_CONFIG_PATH=str(cfg)):
        db = Database(str(Path(folder,'test.db')))
        db.upsert_monitored_chat('oc_a','group','示例群')
        flow = Followups(db,FeishuAdapter(db.get_config))
        flow.adapter._user_dir={'ou_a':'小王','ou_b':'小林'}
        choices = mention_options(flow.recipients())
        def planner(_,payload):
            assert '小王' not in payload and '小林' not in payload
            return {'steps':[dict(kind='signal',condition='测试环境的新版本已经上线',
                                 speaker='⟦引用1⟧',target='⟦引用2⟧',literal='测评已开始',mode='auto')]}
        flow.analyzer._call_llm_json = Mock(side_effect=planner)
        steps,_ = make_plan(flow.analyzer,'等小王把环境弄妥，跟小林说测评已开始','测试环境',choices)
        assert steps[0]['speaker']=='ou_a' and steps[0]['target']=='ou_b'
        def implicit_speaker(_,payload):
            assert "默认发言人" in json.loads(payload) and "ou_a" not in payload
            return {"steps":[dict(kind="signal",condition="环境已部署",speaker="",target="引用1",literal="开始测评")]}
        implicit,_ = make_plan(Mock(_call_llm_json=implicit_speaker),"部署好就跟小林说开始测评","测试环境",choices,"ou_a")
        assert (implicit[0]["speaker"],implicit[0]["target"])==("ou_a","ou_b")
        task = db.create_watch_task('环境准备',[],[],1,[],['oc_a'])
        steps[0]['condition']=steps[0]['phrase']
        flow.save(task['task_id'],dict(source='oc_a',steps=steps),semantic=True)
        def post(mid,chat,who,txt,parent=None):
            db.insert_message_raw(mid,chat,None,None,parent,who,'测试人员','',txt,0,now_ms())
        post('wrong','oc_other','ou_a','上线了')
        post('question','oc_a','ou_b','蓝队 v2.1 测试环境已经部署好了吗？')
        await flow.tick_semantic()
        assert flow.analyzer._call_llm_json.call_count==1
        post('reply','oc_a','ou_a','搞定了','question')
        def decide(_,payload):
            assert json.loads(payload)['watched_task']=='环境准备'
            candidate=json.loads(payload)['candidates'][0]
            assert candidate['who']=='指定确认人' and candidate['text']=='搞定了'
            assert candidate['direct_reply']['text']=='蓝队 v2.1 测试环境已经部署好了吗？'
            return dict(state='met',candidate=0,quote='编造的引文',reason='')
        flow.analyzer._call_llm_json=Mock(side_effect=decide)
        await flow.tick_semantic()
        row=flow.list()[0]
        assert row['status']=='waiting' and row['judged_seq']==0 and row['retry_ms']>now_ms()
        await flow.tick_semantic()
        assert flow.analyzer._call_llm_json.call_count==1
        db._exec("UPDATE followups SET retry_ms=0 WHERE id=?",(row['id'],))
        flow.analyzer._call_llm_json=Mock(return_value=dict(state='met',candidate=0,quote='搞定了',reason='直接回复部署问题',
                                                          task_detail='蓝队 v2.1 测试环境'))
        await flow.tick_semantic()
        await flow.tick_semantic()
        row=flow.list()[0]
        assert row['status']=='simulated' and row['evidence']=='reply' and row['note']=='测评已开始'
        rendered=flow.notification_fields(row)['content']
        assert '具体事项：蓝队 v2.1 测试环境' in rendered and '当前进度：测试环境的新版本已经上线' in rendered
        assert '指定确认人' not in rendered and '测试人员' not in rendered
        private=flow.notification_fields({**row,'topic':'小王已经部署好','task_detail':'小王的项目'})['content']
        assert '小王' not in private and '具体事项' not in private
        assert flow.analyzer._call_llm_json.call_count==1
        pending = {'kind':'ask','task_title':'环境准备','topic':'环境已就绪','requires_file':False}
        fact = {'text':'蓝队 v2.1 的环境正在部署','nearby':[]}
        answer = {'state':'not_met','candidate':0,'quote':'正在部署','task_detail':'蓝队 v2.1'}
        model = Mock(_call_llm_json=Mock(return_value=answer))
        assert judge(model,pending,[fact]) == (None,'','蓝队 v2.1')
        answer['task_detail']='其他项目 v3.2'
        assert judge(model,pending,[fact]) == (None,'','')

if __name__=='__main__':
    with tempfile.TemporaryDirectory() as tmp:
        asyncio.run(verify(tmp))
    print('PASS · 语义计划、身份绑定、直接回复、引文验证、失败重试和一次送达')
