import unittest
from ballot import tally,elect
from impact import refine,dag,explain
import networkx as nx
from core import ModelUnavailable
from round_store import learning_event,link_outcome,put
from tempfile import TemporaryDirectory
from pathlib import Path

class Protocol(unittest.TestCase):
    def test_balanced(self):
        votes={str(i):['x','y'] for i in range(8)}
        votes.update(transaction=['y','x'],resource=['y','x'])
        self.assertEqual(tally(['x','y'],votes,42),('y',dict(x=1,y=2)))
    def test_anonymous(self):
        def ask(p,t):
            self.assertNotIn('sources',str(t['plans']))
            return dict(ranking=sorted(t['plans'],key=lambda k:t['plans'][k]['settings']['a']))
        r={k:dict(proposal=dict(a=v),pick=[k]) for k,v in zip(['A','B','resource'],[2,2,3])}
        shared=dict(measured_round=2,candidates={},history=[],execution_costs={},transaction_budget={},incumbent_tps=1)
        e,d=elect(ask,shared,r,dict(a=1))
        self.assertEqual(len(e['plans']),2)
        self.assertEqual(d['proposal'],dict(a=2))
    def test_refine(self):
        def check(c):
            if c['x']>5:raise ValueError()
        def run(v,role):
            a=dict(revise=dict(x=v),reason='budget')
            return refine(dict(x=3),{'Q1':a,role:a},dict(x=2),set(),check)['x']
        self.assertEqual(run(4,'Q2'),3)
        self.assertEqual(run(4,'transaction'),4)
        self.assertEqual(run(1,'transaction'),3)
        self.assertEqual(run(7,'resource'),3)
    def test_missing(self):
        def offline(*a):raise ModelUnavailable('offline')
        d=dict(pick=['A'],stage1={'x':4})
        shared=dict(candidates={'A':dict(proposal=dict(x=4),risk='?',chain=['a'])},signals_for_review={},
                    clients=1,transaction_budget={})
        g,_=explain(offline,d,shared,{'A':{}},dict(x=1),{'x':[1,5,1]},set(),lambda _:None,{})
        self.assertEqual(d['proposal'],{'x':4})
        self.assertEqual(g['unexplained'],['x'])
    def test_dag_and_handoff(self):
        plan={'a':2,'b':1}
        m=dict(knobs=['a','b'],mechanism='work',condition='load',metrics=[['work','down']],tps='up',why='cost')
        g,_=dag(plan,{'Q1':dict(paths=[m,dict(m,tps='down')])},{'work':3},{'work':5,'tps':1})
        self.assertTrue(nx.is_directed_acyclic_graph(nx.DiGraph(g['edges'])))
        with TemporaryDirectory() as tmp:
            out=Path(tmp)
            put(out,'0-decision.json',dict(impact_dag=g,selected=plan,argument_graph=dict(nodes={},edges=[]),decision=dict(incumbent_round=0)))
            self.assertIsNone(learning_event(out,1))
            link_outcome(out,1,dict(trial=plan,metrics={'tps':2},reference={'tps':1},signals={'work':4},outcome=[]))
            self.assertEqual(learning_event(out,1)['impact']['nodes']['Q1:0:0']['actual'],4)
