"""Offline integration test for upstream ranking, reward and A2C, using synthetic observations."""
import worker
import sys
import contextlib
import io
from unittest.mock import patch
from types import SimpleNamespace
import re
import numpy as np
import torch
torch.set_num_threads(1)
import transformers
from search.objectives import Objective
from stable_baselines3 import A2C

class Fake:
    def __call__(self,s,labels):
        return dict(labels=labels,scores=[1/len(labels)]*len(labels))

class DB(worker.Adapter):
    def evaluate(self):
        self.calls+=1
        return dict(error=False,throughput=10+len(self.cfg))

def test():
    with patch.object(transformers,'pipeline',return_value=Fake()), \
         patch.object(transformers.BertModel,'from_pretrained',return_value=None), \
         patch.object(transformers.BertTokenizerFast,'from_pretrained',return_value=None):
        from environment.zero_shot import NlpTuningEnv,HintOrder
        from doc.collection import HintType
    db=DB({'sort_buffer_size':[32768,2**26,1]})
    db.calls=0
    h=SimpleNamespace(doc_id=0,hint_type=HintType.ABSOLUTE,param=re.match('.*','sort_buffer_size'),
                val_unit='',float_val=1048576,passage='test',recommendation='test',value=re.match('.*','1048576'))
    from collections import Counter
    docs=SimpleNamespace(nr_docs=1,param_counts=Counter(sort_buffer_size=20),
                         param_to_hints={'sort_buffer_size':[(0,h)]*20})
    with contextlib.redirect_stdout(io.StringIO()):
        env=NlpTuningEnv(docs,128,HintOrder.BY_STRIDE,db,db,dict(memory=8*2**30,disk=10**10,cores=48),
                         20,2,.1,1.,Objective.THROUGHPUT)
        env.reset()
        model=A2C('MlpPolicy',env,verbose=0,normalize_advantage=True)
        for _ in range(10):model.learn(total_timesteps=1)
    assert db.calls==3,db.calls
    print('offline synthetic test passed: 1 baseline and 2 candidate calls',file=sys.stderr)

if __name__=='__main__':test()
