"""Non-database tests of the paired50 scoring rule (same PYTHONPATH as paired50)."""
import unittest
from unittest.mock import patch
import paired_queue as q

class Score(unittest.TestCase):
    def test_both_methods(self):
        for method in ('gpt','agent'):
            for n,rates,expected in [(0,[91,100,98],100),(1,[101,110,102,108],101),
                                      (2,[111,106,99,105],99),(3,[100],100),
                                      ('control',[98,100,102],102),('winner',[118,106,115],106)]:
                with self.subTest(method=method,n=n):
                    samples=[dict(cost=-r,rate=r,p95_ms=1,metric={}) for r in rates]
                    with patch.object(q,'CONSERVATIVE_SCORING',True),patch.object(q,'trial',side_effect=samples) as t:
                        result=q.evaluate('twitter',method,n,{},-100,n==0 or isinstance(n,str))
                        self.assertEqual(t.call_count,len(rates))
                        self.assertEqual(result['rate'],expected)
                        self.assertEqual(result['cost'],-expected)
    def test_single_candidate_with_max_baseline(self):
        for method in ('gpt','agent'):
            for n,rates,expected in [(0,[80,95,90],95),(1,[105],105),(2,[80],80)]:
                obs=[dict(cost=-r,rate=r,p95_ms=1,metric={}) for r in rates]
                with patch.object(q,'SINGLE_TRIAL',True),patch.object(q,'CONSERVATIVE_SCORING',True),patch.object(q,'trial',side_effect=obs) as t:
                    result=q.evaluate('twitter',method,n,{},-95,n==0)
                    self.assertEqual((t.call_count,result['rate']),(len(rates),expected))
if __name__=='__main__':unittest.main()
