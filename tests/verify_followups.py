"""V2 regression checks. Uses a temporary database and an in-memory Feishu sender."""
import asyncio
import json
import os
import sys
import tempfile
from pathlib import Path
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from backend.db import Database, now_ms
from backend.feishu_adapter import FeishuAdapter
from backend.followup import Followups, RecipientUnavailable, AVAILABILITY_ERROR, draft, evidence_type


async def verify(folder):
    config = Path(folder, 'config.json')
    config.write_text(json.dumps({'feishu':{'source_mode':'lark_cli'}}))
    with patch.dict(os.environ, WMA_CONFIG_PATH=str(config)):
        db = Database(str(Path(folder,'test.sqlite3')))
        source, target = 'oc_team', 'ou_B'
        db.upsert_monitored_chat(source, 'group', 'A群')
        db.upsert_monitored_chat('oc_dm_B', 'p2p', 'B同事')
        task = db.create_watch_task('篮球测试', [], [], 1, [], [source])
        flow = Followups(db, FeishuAdapter(db.get_config))
        flow.adapter._self_open_id, flow.adapter._self_name = 'ou_owner', '任务发起人甲'
        flow.adapter._user_dir[target] = "B同事"
        flow.adapter._user_dir["ou_t"] = "测试员"
        flow.command = AsyncMock()
        steps = draft('明天下午六点测试没完成就问下进展，完成后把结果发给B同事进行下一步分析','篮球测试',flow.recipients())
        assert [s['kind'] for s in steps]==['ask','forward'] and steps[0]['due_ms']>now_ms()
        file_step = draft('收到设计稿后发给B同事','新包装',flow.recipients())[0]
        assert file_step['requires_file']
        assert evidence_type({'clean_text':'[文件] 新包装.psd'},'新包装',requires_file=True)=='result'
        assert not evidence_type({'clean_text':'新包装结果：已完成'},'新包装',requires_file=True)
        for s in steps:
            s.update(target=target,mode='auto',speaker="ou_t")
        try:
            flow.save(task['task_id'], dict(source=source,topic='篮球测试',steps=[{**steps[0], 'target':source}]))
        except ValueError:
            pass
        else:
            raise AssertionError('必须拒绝以群聊为发送目标')
        flow.save(task['task_id'],dict(source=source,topic='篮球测试',steps=steps))
        def post(mid,text,chat=source,parent=None):
            db.insert_message_raw(mid,chat,None,None,parent,'ou_t','测试员','',text,0,now_ms())
        post('other','篮球测试结果：10项通过',target)
        db.insert_message_raw('other-person',source,None,None,None,target,'B同事','','篮球测试结果：10项通过',0,now_ms())
        post('draft','篮球测试初步结果：还有5项没测完')
        await flow.tick()
        flow.command.assert_not_called()
        post('done','篮球测试已完成，报告稍后发')
        await flow.tick()
        assert {a['kind']:a['status'] for a in flow.list()}=={'ask':'skipped','forward':'waiting'}
        post('file','[文件] 最终测试报告.xlsx',parent='done')
        calls=[]
        restricted = False
        async def cli(args,*,identity,cwd=None):
            calls.append((identity,args))
            if identity=='user':
                if args[:2]==['im','chats']:
                    return {'restricted_mode_setting':{'status':restricted,'message_has_permission_setting':'all_members','download_has_permission_setting':'all_members'}}
                if args[0]=='api':
                    return {'items':[{'chat_id':source,'message_id':'file','msg_type':'file','body':
                                      {'content':json.dumps({'file_key':'file_test','file_name':'篮球测试报告.xlsx'})}}]}
                assert args[1]=='+messages-resources-download'
                Path(cwd,'篮球测试报告.xlsx').write_bytes(b'fixture')
                return {'path':'篮球测试报告.xlsx'}
            assert identity=='bot' and args[:4]==['im','+messages-send','--user-id',target]
            assert '--file' not in args and 'https://example.feishu.cn/file/report' in args[5]
            raise ValueError('收件人不可达')
        flow.command=cli
        async def share(action, folder, filename):
            assert action['target']==target and Path(folder,filename).read_bytes()==b'fixture'
            return 'https://example.feishu.cn/file/report'
        with patch.object(flow,'share_private_file',side_effect=share) as share_file:
            await flow.tick()
            share_file.assert_awaited_once()
        step=next(a for a in flow.list() if a['kind']=='forward')
        assert step['status']=='check' and step['forwarded'] and step['evidence']=='file'
        await flow.tick()
        assert [identity for identity,_ in calls]==['user','user','user','bot']
        restricted=True
        try:
            await flow.delivery_material(step)
        except ValueError:
            pass
        else:
            raise AssertionError('保密群不能转交内容')
        assert calls[-1][0]=='user' and len(calls)==5
        flow.command=AsyncMock(return_value={'message_id':'om_received'})
        flow.save(task['task_id'],dict(source=source,topic='回归测试',steps=[{**steps[0],'mode':'review'}]))
        aid=next(a['id'] for a in flow.list() if a['status']=='waiting')
        db._exec('UPDATE followups SET due_ms=? WHERE id=?',(now_ms()-500,aid))
        await flow.tick()
        assert db._query_one('SELECT status FROM followups WHERE id=?',(aid,))['status']=='waiting'
        flow.adapter.synced_through[source]=now_ms()
        await flow.tick()
        assert db._query_one('SELECT status FROM followups WHERE id=?',(aid,))['status']=='review'
        await flow.send(aid)
        assert flow.command.await_count==1 and flow.command.await_args.kwargs["identity"]=="bot"
        ask_text = flow.command.await_args.args[0][5]
        assert '提醒发起人：任务发起人甲' in ask_text and '尚未收到「回归测试」的确认' in ask_text
        flow.save(task['task_id'],dict(source=source,topic='体能测试',steps=[steps[1]]))
        post('result','体能测试结果：12项通过')
        async def send_text(args,*,identity,cwd=None):
            if args[:2]==['im','chats']:
                assert identity=='user'
                return {'restricted_mode_setting':{'status':False,'message_has_permission_setting':'all_members'}}
            if args[0]=='api':
                assert identity=='user'
                return {'items':[{'chat_id':source,'message_id':'result','msg_type':'text','body':
                                  {'content':'{"text":"体能测试结果：12项通过"}'}}]}
            assert identity=='bot' and args[:4]==['im','+messages-send','--user-id',target]
            assert '12项通过' in args[args.index('--text')+1]
            assert '已收到与「体能测试」相关的结果' in args[args.index('--text')+1]
            return {'message_id':'om_result_receipt'}
        flow.command=AsyncMock(side_effect=send_text)
        await flow.tick()
        await flow.tick()
        assert flow.command.await_count==3
        assert next(a for a in flow.list() if a['topic']=='体能测试')['status']=='sent'
        assert not evidence_type({'clean_text':'篮球测试报告稍后提供'},'篮球测试')
        flow.adapter._user_dir.update({"ou_s":"示例同事甲", "ou_r":"示例同事乙"})
        signal = draft("示例同事甲说部署好了  就自动发消息给示例同事乙 说测评已开始", "", flow.recipients())[0]
        assert (signal["kind"],signal["speaker"],signal["target"],signal["note"]) == (
            "signal","ou_s","ou_r","测评已开始")
        flow.save(task["task_id"], {"source":source,"topic":signal["phrase"],"steps":[signal]})
        flow.adapter.app_id='cli_test'
        available=False
        keys=[]
        async def notify(args,*,identity,cwd=None):
            assert identity=="bot"
            if args[0]=='api':
                assert args[1:3]==['POST','/open-apis/application/v6/applications/cli_test/visibility/check_white_black_list']
                assert json.loads(args[args.index('--data')+1])=={'user_ids':['ou_r']}
                return {'user_visibility_list':[{'user_id':'ou_r','in_white_list':available,'in_black_list':False}]}
            assert args[:5]==["im","+messages-send","--user-id","ou_r","--text"]
            assert args[5]=="【任务提醒】篮球测试\n提醒发起人：任务发起人甲\n当前进度：部署好了。\n通知内容：测评已开始"
            keys.append(args[args.index('--idempotency-key')+1])
            if not available:
                raise RecipientUnavailable(AVAILABILITY_ERROR)
            return {"message_id":"om_signal"}
        flow.command=AsyncMock(side_effect=notify)
        for mid,chat,who,txt in [
            ("a",source,"ou_other","部署好了"),("b",target,"ou_s","部署好了"),
            ("c",source,"ou_s","部署好了吗？"),("d",source,"ou_s","还没部署好"),
            ("e",source,"ou_s","如果部署好了就通知你")]:
            db.insert_message_raw(mid,chat,None,None,None,who,"同事","",txt,0,now_ms())
        await flow.tick()
        flow.command.assert_not_called()
        db.insert_message_raw("f",source,None,None,None,"ou_s","示例同事甲","","已经部署好了，可以开始。",0,now_ms())
        await flow.tick()
        await flow.tick()
        flow.command.assert_awaited_once()
        blocked=next(a for a in flow.list() if a['kind']=='signal')
        assert blocked['status']=='unavailable' and blocked['evidence']=='f'
        db._exec("UPDATE followups SET status='check',error=?,retry_ms=0 WHERE id=?",(AVAILABILITY_ERROR,blocked['id']))
        Followups(db,flow.adapter)
        assert not await flow.resume_available_notifications()
        assert len(keys)==1
        available=True
        db._exec("UPDATE followups SET retry_ms=0 WHERE id=?",(blocked['id'],))
        assert await flow.resume_available_notifications()
        assert not await flow.resume_available_notifications()
        assert len(keys)==2 and keys[0]==keys[1]
        assert next(a for a in flow.list() if a["kind"]=="signal")["status"]=="sent"
        assert next(a for a in flow.list() if a['forwarded'])['status']=='check'
        # A fixed workflow must never send a different rule's content or recipient.
        route = {k:blocked[k] for k in ('task_id','source','speaker','target','note','mode')}
        route.update(url='https://example.feishu.cn/base/automation/webhook/event/test',token='fixture')
        Path(folder,'notification_workflow.json').write_text(json.dumps(route))
        assert not flow.submit_configured_workflow({**blocked,'target':'ou_other'})
        assert not flow.submit_configured_workflow({**blocked,'note':'其他文案'})
        flow.save(task['task_id'],{'source':source,'topic':signal['phrase'],'steps':[signal]})
        next_id=next(a['id'] for a in flow.list() if a['kind']=='signal' and a['status']=='waiting')
        db.insert_message_raw('next-signal',source,None,None,None,'ou_s','测试人员','','部署好了',0,now_ms())
        flow.adapter._self_name = '稍后登录的用户'
        flow.command.reset_mock()
        with patch('backend.followup.http.client.HTTPSConnection') as connection:
            response=connection.return_value.getresponse.return_value
            response.status=200
            response.read.return_value=b'{"code":0}'
            await flow.tick()
            await flow.tick()
            request = connection.return_value.request
            request.assert_called_once()
            assert request.call_args.args == ('POST','/base/automation/webhook/event/test')
            assert request.call_args.kwargs['headers'] == {'Authorization':'Bearer fixture','Content-Type':'application/json'}
            assert json.loads(request.call_args.kwargs['body']) == {
                'title':'【任务提醒】篮球测试',
                'content':'提醒发起人：任务发起人甲\n当前进度：部署好了。\n通知内容：测评已开始'}
            flow.command.assert_not_called()
        assert db._query_one('SELECT status,delivery FROM followups WHERE id=?',(next_id,))=={
            'status':'workflow_submitted','delivery':'base_workflow'}
        # A private handoff must not upload report bytes or notify anyone until the link is closed.
        private_step = {**steps[1], 'mode':'auto', 'file_delivery':'attachment'}  # Older client.
        flow.save(task['task_id'],dict(source=source,topic='交接验收',steps=[private_step]))
        post('drive-file','[文件] 交接验收结果.pdf')
        secured = False
        downloads = 'anyone_can_view'
        grants = []
        contents = []
        url = 'https://example.feishu.cn/file/test'
        async def drive_cli(args,*,identity,cwd=None):
            if args[:2]==['im','chats']:
                return {'restricted_mode_setting':{'status':False,'message_has_permission_setting':'all_members',
                                                   'download_has_permission_setting':'all_members'}}
            if args[0]=='api':
                return {'items':[{'chat_id':source,'message_id':args[2].rsplit('/',1)[1],'msg_type':'file',
                                  'body':{'content':'{"file_key":"file1","file_name":"交接验收结果.pdf"}'}}]}
            if args[:2]==['im','+messages-resources-download']:
                Path(cwd,'交接验收结果.pdf').write_bytes(b'report')
                return {}
            if args[:2]==['im','+messages-send']:
                assert identity=='bot' and '--file' not in args and url in args[5]
                raise RecipientUnavailable(AVAILABILITY_ERROR)
            assert identity=='user'
            if args[1]=='+upload':
                contents.append(Path(cwd,args[args.index('--file')+1]).read_bytes())
                assert (contents[-1]==b'report') == ('--file-token' in args)
                return {'file_token':'test'}
            if args[1]=='permission.public':
                if args[2]=='patch':
                    assert json.loads(args[args.index('--data')+1]) == {
                        'share_entity':'only_full_access','link_share_entity':'closed','security_entity':'anyone_can_view'}
                return {'permission_public':{'share_entity':'only_full_access','link_share_entity':'closed' if secured else 'tenant_readable',
                                             'security_entity':downloads}}
            if args[1]=='metas':
                return {'metas':[{'url':url,'doc_token':'test'}]}
            assert args[1:3]==['permission.members','create'] and '--need-notification' in args
            grants.append(json.loads(args[args.index('--data')+1]))
            return {'member':grants[-1]}
        flow.command=AsyncMock(side_effect=drive_cli)
        await flow.tick()
        assert b'report' not in contents and not grants
        secured=True
        downloads='anyone_can_edit'
        flow.save(task['task_id'],dict(source=source,topic='交接验收',steps=[private_step]))
        post('download-disabled','[文件] 交接验收结果.pdf')
        await flow.tick()
        assert b'report' not in contents and not grants
        downloads='anyone_can_view'
        flow.save(task['task_id'],dict(source=source,topic='交接验收',steps=[private_step]))
        # A freshly enabled action observes a new message, never a retry of the blocked one.
        post('drive-file2','[文件] 交接验收结果.pdf')
        await flow.tick()
        shared=next(s for s in flow.list() if s['topic']=='交接验收' and s['shared_url'])
        assert shared['status']=='unavailable' and shared['shared_url']==url and shared['forwarded']
        assert grants==[{'member_id':target,'member_type':'openid','perm':'view','type':'user'}]
        count=flow.command.await_count
        await flow.send(shared['id'],retry=True)
        assert flow.command.await_count==count+1 and contents.count(b'report')==1 and len(grants)==1
        print('PASS · 提醒与推进、自动转交、部分成功防重发、旧拒投记录恢复及范围开放后仅补发一次')

if __name__=='__main__':
    with tempfile.TemporaryDirectory() as folder:
        asyncio.run(verify(folder))
