import unittest
from adaptive import decode, wl, cluster, distance
from trial import mapping
from core import signature

class AdaptiveTest(unittest.TestCase):
    def test_structure(self):
        a=decode('-> Sort\n    -> Nested loop inner join\n        -> Index lookup on a\n        -> Table scan on b','select',[])
        b=decode('-> Nested loop inner join\n    -> Sort\n        -> Index lookup on a\n    -> Table scan on b','select',[])
        def counts(v):return {k:n for k,n in wl(v).items() if k.startswith('0:')}
        self.assertEqual(counts(a),counts(b))
        self.assertNotEqual(wl(a),wl(b))
        a['children'][0]['children'][0]['children'].reverse()
        self.assertIn('1:nested_loop(table_scan,index_lookup)',wl(a))

    def test_fallback(self):
        for tree in ['<not executable by iterator executor>','-> Rows fetched before execution']:
            t=decode(tree,'update',[dict(access_type='range')])
            self.assertEqual(t['source'],'JSON')
            self.assertIn('0:access_range',wl(t))
            self.assertIn('0:update',wl(t))

    def test_k(self):
        rows={i:dict(wl={'op':1},stat={}) for i in range(6)}
        self.assertEqual(len(cluster(rows)['groups']),1)
        for i in rows:
            rows[i]['wl']={str(i//2):1}
            rows[i]['stat']={'rows':i//2}
        self.assertEqual(cluster(rows)['groups'],[[0,1],[2,3],[4,5]])
        self.assertEqual(distance(rows[0],rows[2]),distance(rows[2],rows[0]))

    def test_mapping(self):
        sql='select x from t'
        data=dict(groups=[['T01']],rows=dict(T01=dict(signature=signature(sql))))
        _,groups=mapping(data,[dict(id='a',sql=sql),dict(id='b',sql=sql),dict(id='c',sql='update t set x=1')])
        self.assertEqual(groups,{'C1':['a','b'],'other':['c']})
