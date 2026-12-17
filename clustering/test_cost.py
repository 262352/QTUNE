import unittest
from cost_cluster import operator_times, response, choose, partition, compare, features


class TestCost(unittest.TestCase):
    def test_loops_and_rounding(self):
        tree="""-> Nested loop inner join (actual time=1..5 rows=10 loops=1)
    -> Table scan on t (actual time=1..2 rows=10 loops=1)
    -> Index lookup on a (actual time=0.1..0.2 rows=1 loops=10)"""
        a,c=operator_times(tree)
        self.assertEqual(a,{"scan":2,"lookup":2,"join":1})
        self.assertEqual(c,0)
        a,c=operator_times(tree.replace("1..5","1..3"))
        self.assertEqual(a["join"],0)
        self.assertEqual(c,1)

    def test_precomputed(self):
        tree="-> Rows fetched before execution (actual time=120e-6..181e-6 rows=1 loops=1)"
        self.assertIsNone(features([{"trees":[tree]}]))

    def test_cost_separates(self):
        rows={k:{"profiles":[{"scan":1,"sort":1}]} for k in "ab"}
        f={"a":{"share":{"scan":1},"ms":1},"b":{"share":{"sort":1},"ms":100}}
        self.assertEqual(len(partition(rows)),1)
        self.assertEqual(len(partition(rows,metric=lambda i,j:compare(rows,f,i,j))),2)

    def test_response(self):
        samples=[{"base":[2],"good":[1],"bad":[4]}]*9
        scores=response([dict(samples=samples)],list(samples[0]))
        self.assertEqual(choose(scores),"good")
        self.assertEqual(scores["bad"]["signal"],"-")
        self.assertEqual(scores["base"]["signal"],".")


if __name__=="__main__":
    unittest.main()
