import json
import unittest
from unittest.mock import patch
import torch
from alignment import pairs,agglomerate
from agents import GlobalAgent
from resources import validate,plan,IO,IOM,HIGH,LOW,POOL,REDO,LOG,JOIN,SORT
from core import KNOBS


class Tests(unittest.TestCase):
    def setUp(self):
        self.s=dict(current={k:128*1024 for k in KNOBS},db_bounds={k:[0,2**40] for k in KNOBS},
                    connections=2,pool_step=1024,system=dict(available=2**26),status={},
                    disks={"d":dict(dev=1,free=2**26)},data="d",redo="d",tmp=["d"])
        self.s["current"][REDO]=16*1024**2
        self.p=plan(self.s)
        self.base=self.s["current"]

    def test_positives(self):
        a=torch.tensor([[1.,1.,0.],[1.,1.,0.],[1.,0.,1.],[1.,0.,0.]])
        pos,w=pairs(a)
        self.assertEqual(pos[0,1].item(),1)
        self.assertEqual(pos[0,2].item(),0)
        self.assertGreater(w[0,2].item(),0)
        self.assertEqual(w[0,3].item(),0)

    def test_clusters(self):
        z=torch.tensor([[1.,0.],[0.,1.],[1.,0.]])
        self.assertEqual(agglomerate(z),[[0,2],[1]])

    def test_joint(self):
        trial=self.base.copy()
        for k in [SORT,JOIN]:
            trial[k]=self.base[k]+8*1024**2
            validate(dict(self.base,**{k:trial[k]}),self.s,self.p)
        with self.assertRaisesRegex(ValueError,"memory"):
            validate(trial,self.s,self.p)

    def test_constraints(self):
        for changes in ({LOW:self.base[HIGH]+1},{IOM:self.base[IO]-1},
                        {POOL:1234},{IO:self.base[IO]+1},{LOG:-1},{REDO:128*1024**2}):
            with self.assertRaises(ValueError):
                validate(dict(self.base,**changes),self.s,self.p)

    def test_memory_and_disk_follow_probe(self):
        self.s["system"]["available"]//=2
        self.s["disks"]["d"]["free"]//=2
        p=plan(self.s)
        self.assertLess(p["bounds"][POOL][1],self.p["bounds"][POOL][1])
        self.assertLess(p["bounds"][REDO][1],self.p["bounds"][REDO][1])

    def test_votes(self):
        reports=[dict(time_ps=w,proposals={SORT:dict(score=1,value=v)})
                 for w,v in [(2,262144),(1,524288)]]
        self.assertEqual(GlobalAgent().coordinate(reports,self.s,self.p)["changes"],{SORT:262144})

    def test_bad_model(self):
        with patch("agents.local_chat",return_value={"changes":{"unknown":1}}):
            with self.assertRaises(ValueError):
                GlobalAgent("mock").coordinate([],self.s,self.p)

    def test_feedback(self):
        from feedback import feedback
        def row(i,n,v):
            return dict(id=i,calls=n,ps=n*v*10**9)
        before=[row("a",30,10),row("b",30,20),row("c",30,30)]
        after=[row("a",60,8),row("b",25,24),row("d",5,4)]
        x=feedback(after,before)
        self.assertEqual([q["state"] for q in x.values()],["faster","slower","unknown","unknown"])
        self.assertEqual(x["b"]["extra_ms"],100)
        self.assertEqual(x["b"]["mean_ms"],24)
        self.assertGreater(x["b"]["priority"],x["b"]["time_fraction"])

    def test_interval(self):
        from feedback import interval, COUNTERS
        a=dict(id="a",**dict.fromkeys(COUNTERS,100))
        b=dict(a,calls=130,ps=105)
        self.assertEqual(interval([a],[b])[0]["calls"],30)
        with self.assertRaises(ValueError):
            interval([b],[a])

    def test_joint_conflict(self):
        from council import joint,conflicts,check
        x={"a":{"proposal":{SORT:65536}},"b":{"proposal":{SORT:262144}}}
        feasible,rejected=joint(x,self.s,[])
        self.assertEqual(len(feasible),3)
        self.assertTrue(rejected)
        self.assertIn(SORT,conflicts(x))
        with self.assertRaises(ValueError):
            check(self.s,{POOL:1024})

    def test_llm_invalid(self):
        from council import decide
        with patch("council.ask",return_value={"option":"SQL"}):
            with self.assertRaises(ValueError):
                decide("",{},{"hold":{}},["a"])

    def test_guard(self):
        from online import accepts
        self.assertFalse(accepts(dict(tps=120,p95=111),dict(tps=100,p95=100)))
        self.assertTrue(accepts(dict(tps=103,p95=101),dict(tps=100,p95=100)))

    def test_estimate(self):
        from estimates import summarize,explain
        q=summarize({"query_block":{"cost_info":{"query_cost":"3.5"},
                    "ordering_operation":{"using_filesort":True,"table":{"table_name":"t","access_type":"ALL"}}}})
        self.assertEqual(q["flags"],["using_filesort"])
        self.assertEqual(q["optimizer_cost"],3.5)
        with self.assertRaises(ValueError):
            explain([],{SORT:"1;SELECT 2"})

    def test_disk_insufficient(self):
        with self.assertRaises(ValueError):
            plan(self.s,temp_per_session=2**27)


if __name__=="__main__":
    unittest.main()
