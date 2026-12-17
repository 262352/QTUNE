import unittest
from proposal_fit import fit,identify,digest,OP
from opportunities import RULES

class FitTest(unittest.TestCase):
    def test_id(self):
        ids={'abc':'T01','def':'T02','ghi':'T02'}
        for f in ['T01','ABC','C1']:
            x=identify(dict(focus=f,metric='abc.mean_ms'),list(ids),ids,'C1',{})
            self.assertEqual(x['focus'],'abc')
        with self.assertRaises(ValueError):digest('T02',list(ids),ids)
        with self.assertRaises(ValueError):identify(dict(focus='def',metric='abc.mean_ms'),list(ids),ids,'C1',{})
    def test_size(self):
        k='innodb_buffer_pool_size'
        b={k:16,'innodb_buffer_pool_instances':2}
        for v,w in [(33,32),(100,40),(1,8)]:
            self.assertEqual(fit({k:v},b,{k:[8,42,2]},4)[k],w)
        with self.assertRaises(ValueError):fit({k:17},b,{k:[8,42,2]},4)
    def test_bka(self):
        a,b,c=[OP+k for k in ['batched_key_access','mrr','mrr_cost_based']]
        init={a:0,b:0,c:1}
        bounds={k:[0,1,1] for k in init}
        self.assertEqual(fit({a:1},init,bounds,1),{a:1,b:1,c:0})
        with self.assertRaises(ValueError):fit({a:1,b:0},init,bounds,1)
    def test_io(self):
        a,b='innodb_io_capacity','innodb_io_capacity_max'
        init={a:200,b:2000}
        bounds={k:[100,4000,1] for k in init}
        self.assertEqual(fit({a:3000},init,bounds,1),{a:3000,b:3000})
        self.assertEqual(fit({a:900},init,bounds,1),{a:900})
    def test_neutral(self):
        for term in ['prefer a single','best single','strongest single','prefer multiple']:
            self.assertNotIn(term,RULES.lower())
