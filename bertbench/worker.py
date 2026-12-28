"""Run author DocCollection, NlpTuningEnv and A2C. Database calls go to a locked parent."""
import json, sys, random, os
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
SRC=ROOT/'sources/dbbert'
sys.path.insert(0,str(SRC/'src'))
out=sys.stdout
sys.stdout=sys.stderr
def rpc(op,**kw):
    print(json.dumps(dict(op=op,**kw)),file=out,flush=True)
    return json.loads(input())

class Adapter:
    def __init__(self,domains):
        self.domains=domains
        self.reset_config()
    def reset_config(self):self.cfg={}
    def reconfigure(self):pass
    def print_stats(self):pass
    def all_params(self):return sorted(self.domains)
    def is_param(self,k):return k in self.domains
    def normalized(self,k,s):
        from parameters.util import convert_to_bytes
        if not self.is_param(k):return None
        x=convert_to_bytes(str(s))
        lo,hi,unit=self.domains[k]
        if x is None or not lo<=x<=hi:return None
        return int(x)//unit*unit
    def can_set(self,k,s):return self.normalized(k,s)!=None
    def set_param_smart(self,k,s):
        v=self.normalized(k,s)
        if v is None:raise ValueError(k)
        self.cfg[k]=v
        return True
    def evaluate(self):
        ret=rpc('evaluate',cfg=self.cfg)
        if ret.get('finished'):raise SystemExit(0)
        return ret

def main():
    from environment.zero_shot import NlpTuningEnv,HintOrder
    from doc.collection import DocCollection
    from search.objectives import Objective
    from stable_baselines3 import A2C
    from stable_baselines3.common.utils import set_random_seed
    import numpy as np, torch
    args=rpc('init')
    db=Adapter(args['domains'])
    docs=DocCollection(str(SRC/'demo_docs/mysql100'),db,128,1,1)
    rpc('hints',count=int(sum(len(v) for v in docs.param_to_hints.values())))
    for workload in args['work']:
        rpc('workload',name=workload)
        set_random_seed(0)
        random.seed(1)
        np.random.seed(1)
        torch.manual_seed(0)
        env=NlpTuningEnv(docs=docs,max_length=128,hint_order=HintOrder.BY_STRIDE,
            dbms=db,benchmark=db,hardware=args['hardware'],hints_per_episode=20,
            nr_evals=2,scale_perf=0.1,scale_asg=1.,objective=Objective.THROUGHPUT)
        env.reset()
        model=A2C('MlpPolicy',env,verbose=0,normalize_advantage=True)
        for _ in range(100000):
            model.learn(total_timesteps=1)
            if rpc('progress')['done']:break
        else:raise RuntimeError('incomplete budget')

if __name__=='__main__':main()
