"""Security and regression checks. No owner key or live changes required."""
import contextlib, io, os, sqlite3, unittest, json
from unittest.mock import patch
import engine as e
import flow as f
import locks

class Campaign(unittest.TestCase):
    def setUp(self):
        env=patch.dict(os.environ,{'FLOW_TICKETS':'','FLOW_OWNER':''})
        env.start()
        self.addCleanup(env.stop)
        self.c=sqlite3.connect(':memory:')
        self.c.row_factory=sqlite3.Row
        self.c.execute('pragma foreign_keys=on')
        self.addCleanup(self.c.close)
        with contextlib.closing(e.get_conn()) as c: c.backup(self.c)
        e.rollback_to_checkpoint(self.c,'C-468',False)
        self.start=f.current(e,self.c)
        self.orig=e.get_meta(self.c,f.KEY)
    def advance(self,n,apply=True):
        with contextlib.redirect_stdout(io.StringIO()) as out:f.advance(e,self.c,n,apply)
        return out.getvalue()
    def scene(self,id,dt,changes=None,cp=''):
        e.commit_event(self.c,id,*f.stamp(self.start+dt),'L-TEST','SCENE',['PC-MIKATA'],
            'На стіні видно відблиск світла.',payload={'flow':changes or {}},checkpoint=cp,rebuild_md=False)
    def sample(self):
        s=f.read(e,self.c)
        s.update(auto=False,q=[],heads={},actions={},managed=['T-002'])
        data=[dict(thread='T-002',i=i,t=self.start+i,loc='L-YAGA-WORKSHOP' if i==2 else 'L-OTHER',
                   text='За вікном блимає світло номер '+str(i),cue='Засвітилося вікно.',obs={},
                   why='Перевірка електрики.',**{'if':'skip' if i==3 else '', 'set':'lit'}) for i in range(1,5)]
        owner={}
        locks.seal_chain(s,data,owner,{i:'S00'+str(i) for i in range(1,5)})
        with self.c:f.save(e,self.c,s)
        self.codes={k:k+'.'+v['key'] for k,v in owner.items()}
        return s
    def test_source_and_snapshot(self):
        self.assertEqual(self.start,e.to_abs_min(10,'07:11'))
        self.assertFalse(e.run_audit(self.c)[0])
        self.assertTrue(self.c.execute("select 1 from events where event_id='O-194_1'").fetchone())
        s=f.read(e,self.c)
        self.assertEqual(len(s['q']),310)
        self.assertEqual(len(s['actions']),29)
        self.assertFalse(s.get('used'))
        self.assertFalse(self.c.execute("select 1 from checkpoints where instr(snapshot_json,'flow_v1')>0").fetchone())
    def test_preview_locked(self):
        self.advance(3000,False)
        self.assertEqual(e.get_meta(self.c,f.KEY),self.orig)
        self.sample()
        self.orig=e.get_meta(self.c,f.KEY)
        self.assertIn('S001',self.advance(5000))
        self.assertEqual(f.current(e,self.c),self.start+1)
        self.assertEqual(e.get_meta(self.c,f.KEY),self.orig)
        self.assertFalse(self.c.execute('select 1 from events where seq>1089').fetchone())
    def test_no_bypass(self):
        self.sample()
        self.orig=e.get_meta(self.c,f.KEY)
        with self.assertRaises(locks.Locked):self.scene('X-1',120)
        self.assertEqual(f.current(e,self.c),self.start)
        self.assertEqual(e.get_meta(self.c,f.KEY),self.orig)
    def test_two_factors(self):
        s=self.sample()
        os.environ['FLOW_TICKETS']=self.codes['S002']
        with self.assertRaises(ValueError):locks.open_step(s,s['q'][1])
        with self.assertRaises(locks.Locked):locks.open_step(s,s['q'][0])
        os.environ['FLOW_TICKETS']=self.codes['S001']
        self.assertIn('S002',self.advance(20))
        self.assertFalse(f.read(e,self.c).get('pending'))
        self.assertEqual(f.current(e,self.c),self.start+2)
        self.assertTrue(self.c.execute("select 1 from events where event_id='O-F00001'").fetchone())
    def test_corruption(self):
        s=self.sample()
        os.environ['FLOW_TICKETS']=self.codes['S001']
        s['q'][0]['box']=s['q'][0]['box'][10:]
        with self.assertRaises(ValueError):locks.open_step(s,s['q'][0])
    def test_pending_and_skipped(self):
        self.sample()
        os.environ['FLOW_TICKETS']=' '.join(self.codes.values())
        self.advance(12)
        self.assertEqual(f.read(e,self.c)['pending']['i'],2)
        with self.assertRaises(ValueError):self.scene('X-1',4)
        self.scene('X-2',2,{'resolve':'play'},'C-test')
        self.advance(5)
        self.assertFalse(self.c.execute("select 1 from events where event_id='O-F00003'").fetchone())
        self.assertTrue(self.c.execute("select 1 from events where event_id='O-F00004'").fetchone())
        self.assertFalse(f.read(e,self.c)['heads'])
        e.rollback_to_checkpoint(self.c,'C-test',False)
        self.assertEqual(len(f.read(e,self.c)['q']),2)
        e.rollback_to_checkpoint(self.c,'C-468',False)
        self.assertEqual(e.get_meta(self.c,f.KEY),self.orig)
    def test_replan(self):
        message='Архівіст повернув загублений примірник журналу.'
        self.scene('X-3',0,{'reroute':[dict(thread='T-002',reason='Змінилася домовленість.',steps=[dict(day=10,time='07:12',loc='L-X',text=message,cue='Перевірка.',why='Повернення.')])]})
        s=f.read(e,self.c)
        self.assertNotIn(message,json.dumps(s,ensure_ascii=False))
        self.assertIn('Використано ключ',self.advance(4))
        self.assertTrue(f.read(e,self.c)['pending']['renew'])
        self.assertFalse(e.run_audit(self.c)[0])
    def test_wrong_key_atomic(self):
        self.sample()
        os.environ['FLOW_TICKETS']='S001.'+locks.new_key()
        with self.assertRaises(ValueError): self.advance(90)
        self.assertEqual(f.current(e,self.c),self.start)
    def test_auto_plaintext_and_rollback(self):
        import tempfile
        from pathlib import Path
        self.scene('X-away',0,cp='C-away')
        before=f.read(e,self.c)
        first=locks.next_header(before)
        second=sorted(before['q'],key=lambda n:(n['t'],n['i']))[1]
        with self.assertRaises(ValueError):locks.open_step(before,second)
        out=self.advance(first['t']-self.start)
        self.assertEqual(out.count('Використано ключ'),1)
        s=f.read(e,self.c)
        self.assertNotIn(first,s['q'])
        self.assertEqual(len(s['key_log']),1)
        ref=s['key_log'][0][3]
        done=self.c.execute("select summary from events where event_id=?",(ref,)).fetchone()[0]
        self.assertNotIn('Використано ключ',self.advance(0))
        with tempfile.TemporaryDirectory() as folder:
            f.journals(self.c,folder)
            doc=Path(folder,'STORY.md')
            body=doc.read_text()
            self.assertIn(done,body)
            self.assertNotIn(first['box'],body)
            self.assertIn(second['slot']+' · зашифровано',body)
            e.rollback_to_checkpoint(self.c,'C-away',False)
            f.journals(self.c,folder)
            self.assertNotIn(done,doc.read_text())
            self.assertEqual(f.read(e,self.c)['key_log'],[])
    def test_auto_pending_does_not_repeat(self):
        out=self.advance(300)
        s=f.read(e,self.c)
        self.assertIn('Використано ключ',out)
        self.assertTrue(s.get('pending'))
        self.assertNotIn('Використано ключ',self.advance(1))
        self.assertEqual(f.read(e,self.c),s)
        with self.assertRaises(ValueError):locks.open_step(s,locks.next_header(s))
        with contextlib.redirect_stdout(io.StringIO()) as out:
            with self.assertRaises(ValueError):self.scene('X-blocked',300)
        self.assertFalse(out.getvalue())
        self.assertEqual(f.read(e,self.c),s)
    def test_auto_action_and_delay(self):
        s=f.read(e,self.c)
        name=next(k for k,d in s['actions'].items() if d['slot']=='A005')
        with contextlib.redirect_stdout(io.StringIO()) as out:
            e.commit_event(self.c,'X-action',*f.stamp(self.start),'L-YAGA-WORKSHOP','SCENE',['PC-MIKATA'],
                'Зареєстровано зміну під час огляду.',payload={'flow':{'actions':[name]}},rebuild_md=False)
        self.assertIn('A005',out.getvalue())
        self.scene('X-away',0)
        self.assertIn('D005A',self.advance(1))
        self.assertEqual(len(f.read(e,self.c)['key_log']),2)
        self.assertFalse(e.run_audit(self.c)[0])
    def local_pair(self,condition):
        s=f.read(e,self.c)
        s.update(q=[],heads={},actions={},managed=['T-002'])
        data=[dict(i=800+i,t=self.start+i,thread='T-002',loc='L-OTHER',season=True,
                   why='Дослідна сцена.',cue='Стук у вікно.',text='Перший варіант зустрічі.',obs={},
                   contact=(i==1),guest={'VISITOR':'Зустріч біля вікна.'},**{'set':'example' if i==1 else '',
                   'requires':condition if i==2 else ''}) for i in (1,2)]
        locks.seal_chain(s,data)
        with self.c:f.save(e,self.c,s)
        self.advance(2)
    def test_local_adaptation(self):
        self.local_pair('example')
        with self.assertRaises(ValueError):
            self.scene('X-bad',1,{'resolve':'adapt','actual':{'text':'Опис без джерела.'}})
        self.assertTrue(f.read(e,self.c)['pending'])
        body='Учасник переніс зустріч на вулицю.'
        self.scene('X-ok',1,{'resolve':'adapt','actual':dict(text=body,why='Світло згасло.',obs={},guest={'VISITOR':'Вийшов на вулицю.'})})
        s=f.read(e,self.c)
        self.assertEqual(s['guests']['VISITOR'][0][-1],'Вийшов на вулицю.')
        self.assertEqual(self.c.execute("select summary from events where event_id='O-F00801'").fetchone()[0],body)
        self.advance(2)
        self.assertFalse(f.read(e,self.c).get('pending'))
        self.assertFalse(f.read(e,self.c)['q'])
    def test_missing_dependency(self):
        self.local_pair('other_condition')
        self.scene('X-1',1,{'resolve':'play'})
        self.advance(10)
        s=f.read(e,self.c)
        self.assertTrue(s['pending']['renew'])
        self.assertNotIn('text',s['pending'])
        self.assertEqual(len(s['guests']['VISITOR']),1)
        self.assertEqual(f.current(e,self.c),self.start+2)
if __name__=='__main__':unittest.main()
