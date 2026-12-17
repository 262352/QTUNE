import unittest
from group import groups, build


class Checks(unittest.TestCase):
    def test_overlap(self):
        d=groups({"q1":{"x":1,"y":1},"q2":{"y":1},"q3":{}})
        self.assertEqual(d["overlapping"],1)
        self.assertEqual(d["unassigned"],["q3"])
        self.assertEqual([x["members"]["q1"] for x in d["clusters"]],[.5,.5])

    def test_duplicate_columns(self):
        d=groups({"q1":{"x":1,"y":1},"q2":{"x":1,"y":1}})
        self.assertEqual(d["clusters"],[dict(knobs=["x","y"],members={"q1":1,"q2":1})])

    def test_zero(self):
        self.assertEqual(groups({"q":{}})["covered"],0)

    def test_false_sort(self):
        v=dict(tables=[],flags=[],switch_changes=[])
        r=dict(qid="Q",id="key",sql="select c from t order by c",variants=[v])
        d=build(dict(version="8",sets={"test":[r]},explain_count=1,switches=[]),
                {"key":["sort_buffer_size"]})["workloads"]["test"]["modes"]
        self.assertEqual(d["local"]["covered"],1)
        self.assertEqual(d["plan"]["covered"],0)

    def test_membership_totals(self):
        sets={}
        labels={}
        for name,count in [('tpcc',31),('twitter',7)]:
            sets[name]=[]
            for i in range(count):
                key=name+str(i)
                labels[key]=['sort_buffer_size','join_buffer_size'] if i%2 else ['sort_buffer_size']
                v=dict(tables=[],flags=[],switch_changes=['sample'] if i%3 else [])
                sets[name].append(dict(qid=key,id=key,sql='select c from t',variants=[v]))
        data=build(dict(version='8',sets=sets,explain_count=38,switches=[]),labels)
        for name,d in data["workloads"].items():
            expected=set(d["queries"])
            for mode in d["modes"].values():
                for q in expected:
                    total=sum(c["members"].get(q,0) for c in mode["clusters"])
                    self.assertAlmostEqual(total,0 if q in mode["unassigned"] else 1,places=3)
            self.assertEqual(len(expected),31 if name=="tpcc" else 7)


if __name__=="__main__":
    unittest.main()
