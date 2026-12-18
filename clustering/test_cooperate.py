import unittest
from interaction import build,compact
from cooperate import triggers,check
from unittest.mock import patch

class TestCooperation(unittest.TestCase):
    def test_multibind(self):
        v=dict(access=[dict(table='a',mode='select',columns=['x','x'],index='p')])
        d=build(dict(rows={'T':dict(variants=[v,v])}),{'q':'T','u':'missing'},
                {'one':['q','u']},{'q':dict(calls=20,time_fraction=.2)})
        self.assertEqual(d['tables']['a']['columns']['x'],20)
        self.assertEqual(d['missing'],['u'])
        e,h=compact(d)
        self.assertEqual(e['q'],[['t0','select',['c0']]])
        self.assertEqual(h['t0'][1],20)

    def test_review(self):
        a={'A':dict(proposal={'x':1}),'B':dict(proposal={})}
        hot={'z':[.3,100,{'select':100},{'A':.1,'B':.2},[]]}
        self.assertFalse(triggers(a,hot,{}))
        hot['z'][2]['update']=1
        self.assertEqual(triggers(a,hot,{})['A','B']['shared_hot_objects'],['z'])
        a['B']['proposal']={'x':2}
        self.assertEqual(triggers(a,{}, {})['A','B']['disagree'],['x'])

    def test_guards(self):
        with self.assertRaises(ValueError):check({'x':1,'other':9},{'x':[0,10,1]}, {})
        for x in [True,'1',-1,3,12]:
            with self.assertRaises(ValueError):check({'x':x},{'x':[0,10,2]}, {})

    def test_council(self):
        from cooperate import council
        src={'rows':{'T':dict(variants=[dict(access=[dict(table='tbl',mode='update',columns=['a'],index='pk')])])}}
        stats={i:dict(state='unknown',change_pct=None,calls=30,mean_ms=1,time_fraction=.5,sort_merges=0,tmp_disk=0,priority=.5) for i in ['a','b']}
        obs=dict(metrics={'tps':1},pages={'dirty':3},counters={'commit_calls':1},avg_container_cores=1,tpcc_bytes=2,
            rows=[dict(id=i,calls=30,examined=100,ps=30000) for i in stats])
        s=dict(connections=10,system=dict(available=20,cpus=2),disks={'a':dict(free=30)})
        initial=dict(sort_buffer_size=1,innodb_io_capacity=1,innodb_spin_wait_delay=1)
        h=[dict(config=initial,static={},metrics={'tps':1},trial={},accepted=True,round=0)]
        bounds={k:[1,10,1] for k in initial}
        def fake(p,t):
            role=t['role']
            self.assertNotEqual(role,'coordinator')
            if role=='voter':
                return dict(ranking=sorted(t['plans'],key=lambda k:-len(t['plans'][k]['settings'])))
            if role=='analyst':
                metric=next(iter(t['signals']))
                return dict(paths=[dict(knobs=list(t['selected']),metrics=[[metric,'down']],mechanism='cost',
                            condition='if saturated',tps='up',why='less contention')],
                    arguments=[dict(target='A-1',step=1,metric=metric,relation='uncertain',reason='check')])
            if role=='reviewer':
                self.assertNotEqual(t['expert'],t['assigned_peer'])
                return dict(pick=['A-1','transaction-1','resource-1'],assessment='peer',interaction='compatible',risk='noise',
                    arguments=[dict(target=k,step=1,metric=next(iter(t['signals_for_review'])),
                    relation='uncertain',reason='check') for k in t['peer_candidates']])
            self.assertNotIn('reports',t)
            self.assertEqual(set(t['allowed_knobs']),set(initial))
            name=t['expert']
            knob={'query':'sort_buffer_size','resource':'innodb_io_capacity','transaction':'innodb_spin_wait_delay'}[role]
            diagnosis=dict(owner=role,metric=next(iter(t['signals'])),local='observed',alternative='compare',handoff='verify')
            return dict(evidence='observed',chains=[dict(chain=['cost down','TPS up'],focus=name.lower(),proposal={knob:2 if name=='B' else 3},evidence='observed',
                         metric=(name.lower()+'.mean_ms' if role=='query' else next(iter(t['signals']))),prediction='faster',risk='noise')])
        with patch('cooperate.ask',side_effect=fake),patch('cooperate.check'),patch('cooperate.plan',return_value={'memory_growth':1024}):
            r=council(src,{'a':'T','b':'T'},{'A':['a'],'B':['b']},stats,obs,s,bounds,'prefix',h,{})
        self.assertEqual(len(r['options']['pool']),4)
        self.assertEqual([len(v) for v in r['stage_tables'].values()],[2,1,1])
        self.assertGreater(len(r['election']['plans']),4)
        self.assertIn('sort_buffer_size',r['options']['conflicts'])
        self.assertEqual(len(r['discussion']),4)
        self.assertTrue(h[-1]['joint_chain'])
        self.assertEqual(len(r['selected']),3)
        self.assertIn('final',r['argument_graph']['nodes'])
        self.assertTrue(all(len(x['pick'])==3 for x in r['discussion'].values()))
        self.assertEqual(len(r['annotations']),4)
        self.assertFalse(r['impact_dag']['unexplained'])
        self.assertTrue(all(a in r['argument_graph']['nodes'] and b in r['argument_graph']['nodes'] for a,_,b in r['argument_graph']['edges']))
        self.assertIn('A-B',r['links'])

    def test_chains(self):
        from discussion import bundle
        from opportunities import candidates
        a=dict(proposal={'x':2},metric='wait',chain=['wait down','TPS up'])
        b=dict(a,chain=['different path','TPS up'])
        pool=candidates({'A':dict(opportunities=[a]),'B':dict(opportunities=[b])},[])
        self.assertEqual(pool['A-1']['other_chains'][0]['chain'],b['chain'])
        r=dict(pick=['A-1'],evidence='wait',chain=a['chain'],comparison='single',risk='noise')
        args=(pool,{'x':1},set(),lambda c:None)
        self.assertEqual(bundle(r,*args)['proposal'],{'x':2})
        with self.assertRaises(ValueError):bundle(dict(r,chain=[]),*args)
        with self.assertRaises(ValueError):bundle(dict(r,comparison=''),*args)

    def test_revision(self):
        from opportunities import choose
        pool={'A':{'proposal':{'a':2}},'B':{'proposal':{'a':3,'b':2}}}
        args=(['A','B'],pool,{'a':1,'b':1},set(),lambda c:None)
        self.assertEqual(choose(*args,{'a':4}),{'a':4,'b':2})
        for rev in [{},{'a':1},{'a':False},{'a':4,'extra':1}]:
            with self.assertRaises(ValueError):choose(*args,rev)

    def test_rotation(self):
        from opportunities import candidates,choose,history_state,normalize
        h=[dict(config={'x':i,'y':1},static={},trial={'x':i},accepted=i==1) for i in range(1,4)]
        pool=candidates({'A':dict(opportunities=[dict(proposal={k:4}) for k in 'xy'])},h)
        self.assertNotIn('defer',pool['A-1'])
        base=h[0]['config']
        seen=history_state(h)[0]
        self.assertEqual(choose(['A-2'],pool,base,seen,lambda x:None),{'y':4})
        for value in (1,2,3,True):
            o=dict(focus='a',evidence='measured',metric='ms',prediction='faster',risk='noise',proposal={'x':value})
            with self.assertRaises(ValueError):normalize(o,['x'],{'ms':1},['a'],base,seen,lambda x:None)
    def test_telemetry(self):
        from opportunity_io import diff
        a=dict(t=0,files={},missing=[],hist={('a',1000000000):500},status={'innodb_data_fsyncs':10})
        b=dict(t=2,files={},missing=[],hist={('a',1000000000):519,('a',3000000000):1},status={'innodb_data_fsyncs':14})
        r=diff(a,b,[dict(id='a')])
        self.assertEqual(r['tails']['a'],dict(samples=20,p95_upper_ms=1,p99_upper_ms=3))
        self.assertEqual(r['data_fsyncs_per_s'],2)
    def test_cross_level(self):
        from opportunities import outcomes
        a=dict(choices=[dict(support=['C1'],metric='q.mean_ms',reference_value=10)])
        b=dict(round=1,trial={'k':1},signals={'q.mean_ms':7},metrics={'tps':90},reference={'tps':100})
        r=outcomes([a,b])[0]
        self.assertEqual((r['change_pct'],r['tps_pct']),(-30,-10))


    def test_attribution_repair(self):
        from attribution import recover,diagnosis
        with self.assertRaises(ValueError):
            diagnosis(dict(owner='query',metric='invented'),{'commit_ms':1})
        def fake(prompt,task):
            self.assertIn('prior_diagnoses',task)
            return dict(owner='global',metric='commit_ms',local='slow',alternative='IO',handoff='check file')
        value=recover('', 'resource','resource',{'commit_ms':30},{'transaction_budget':{}},fake)
        self.assertEqual(value['observed'],30)
        self.assertEqual(value['owner'],'resource')

    def test_capacity_render(self):
        from knob_info import render
        changes={'innodb_io_capacity':2000}
        for cap in (2000,4000):
            text=render(changes,dict(changes,innodb_io_capacity_max=cap))
            self.assertIn('innodb_io_capacity_max = '+str(cap),text.splitlines())
        self.assertNotIn('innodb_io_capacity_max',changes)

    def test_round_limit(self):
        from coop10 import check_rounds
        check_rounds(50)
        for n in (0,51):
            with self.assertRaises(ValueError):check_rounds(n)
