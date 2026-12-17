import unittest
from roles import classify, signature


class Roles(unittest.TestCase):
    def test_surface_text_not_sort(self):
        self.assertEqual(signature({"access_type":"ref","using_filesort":False},
                                   "select * from t order by x"), {"lookup":1})

    def test_joint(self):
        p={"nested_loop":[{"access_type":"range"},{"access_type":"eq_ref"}],"using_filesort":True}
        self.assertEqual(signature(p,"select sum(x) from t"),dict(range=1,point=1,join=1,sort=1,aggregate=1))

    def test_dml(self):
        self.assertEqual(signature({"insert":True,"access_type":"ALL"},"insert into x values (1)"),{"write":1})
        self.assertEqual(signature({"access_type":"const"},"select x from y for update"),{"point":1,"locking":1})

    def test_bindings(self):
        rows=[dict(id="Q",plan={"access_type":a},sql="select * from t") for a in ("ref","ALL")]
        self.assertEqual(classify(rows)["Q"]["membership"],{"lookup":.5,"scan":.5})

    def test_unknown(self):
        self.assertEqual(signature({},"select 1"),{"unknown":1})

if __name__=="__main__":
    unittest.main()
