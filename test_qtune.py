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

    def test_disk_insufficient(self):
        with self.assertRaises(ValueError):
            plan(self.s,temp_per_session=2**27)


if __name__=="__main__":
    unittest.main()
