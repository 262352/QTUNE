import unittest
from blackboard import assemble,seeds
from ballot import tally

class TestBoard(unittest.TestCase):
    def test_keep_all_without_synthetic_merges(self):
        pool={k:dict(proposal={k:1},mechanisms=[k],prior_trials=0,support=['query']) for k in 'abcd'}
        branches=seeds(pool,{'query':dict(preferred=['a','b'],alternative='c')},0)
        self.assertEqual(set(branches.values()),set('abc'))
        edits={'query':dict(reviews=[dict(branch='B1',pick=['a','d']),dict(branch='B2',pick=['b','bad'])])}
        plans,notes=assemble(pool,branches,edits,dict.fromkeys(pool,0),set(),lambda cfg:None,1)
        self.assertEqual(len(plans),5)
        self.assertIn('error',notes[1])
        self.assertIn({'a':1,'d':1},[v['settings'] for v in plans.values()])
        self.assertFalse(any(len(v['settings'])>2 for v in plans.values()))

    def test_transaction_weight(self):
        a,b=['A','B'],['B','A']
        winner,s=tally(a,dict(query=a,resource=a,concurrency=b,persistence=b),0)
        self.assertEqual((winner,s['A'],s['B']),('A',2,1))
