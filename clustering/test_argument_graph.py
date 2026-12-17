import unittest,tempfile
from pathlib import Path
from argument_graph import parse_review,resolve
import round_store

class TestEvidence(unittest.TestCase):
    def test_grounding(self):
        a=dict(target='x',metric='cost',step=1,relation='attack',reason='weak')
        def parse(**kw):
            return parse_review(dict(arguments=[dict(a,**kw)]),{'x':dict(chain=['a'])},{'cost':3})
        self.assertEqual(parse()[0]['observed'],3)
        for bad in [dict(target='wrong'),dict(metric='guessed'),dict(step=2),dict(step=True),dict(relation='vote')]:
            with self.assertRaises(ValueError):parse(**bad)
        args={'a':parse()[0]}
        self.assertEqual(resolve(dict(basis=['a']),['x'],args)['unresolved'],['a'])
        self.assertEqual(resolve(dict(basis=['z']),['x'],args)['uncited_paths'],['x'])
        resolve(dict(basis=['a'],responses={'a':'counterevidence'}),['x'],args)
    def test_store(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)
            (p/'0-decision.json').write_text('{"k":2}')
            files=round_store.migrate(p)
            self.assertEqual(len(files),1)
            files[0].unlink()
            self.assertEqual(round_store.read(p,'0-decision.json'),{'k':2})
            for i in range(50):
                round_store.put(p,f'{i}-feedback.json',dict(i=i))
            self.assertEqual(len(list(p.iterdir())),1)
            self.assertEqual(round_store.read(p,'49-feedback.json'),{'i':49})

    def test_link(self):
        with tempfile.TemporaryDirectory() as d:
            out=Path(d)
            cfg={'x':2,'y':1}
            r=dict(selected=cfg,argument_graph=dict(nodes={'final':{}},edges=[]))
            round_store.put(out,'0-decision.json',r)
            h=dict(trial=cfg,reference={'tps':10},metrics={'tps':11},outcome=[])
            for _ in range(2):round_store.link_outcome(out,1,h)
            graph=round_store.read(out,'0-decision.json')['argument_graph']
            self.assertEqual(graph['nodes']['outcome']['actual']['tps'],11)
            self.assertEqual(len(graph['edges']),1)
            with self.assertRaises(ValueError):round_store.link_outcome(out,1,dict(h,trial={'x':2}))

    def test_assignment(self):
        from review_coverage import allocate
        pool={k:dict(mechanisms=[v],support=['A']) for k,v in zip('xyz','aab')}
        out,steps=allocate(pool,['A','B','C'],10)
        self.assertEqual(out['A'],[])
        self.assertEqual(sorted(sum(out.values(),[])),['x','y','z'])
        self.assertEqual([s['new_families'] for s in steps],[1,1,0])
        self.assertEqual(allocate(pool,['A','B','C'],10)[0],out)
