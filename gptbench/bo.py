"""Use upstream GPTuner's search spaces, Latin hypercube design and SMAC optimizer."""
import os, sys, contextlib, io, tempfile, json, time
from types import SimpleNamespace
from knowledge import SRC, KG, save, read
sys.path.insert(0,str(SRC/'src'))
from space_optimizer.coarse_space import CoarseSpace
from space_optimizer.fine_space import FineSpace
from ConfigSpace import ConfigurationSpace, Configuration, CategoricalHyperparameter
from smac import Scenario, HyperparameterOptimizationFacade, initial_design, intensifier
from smac.runhistory.dataclasses import TrialValue
class Rejected(Exception):pass
def objective(config,seed=0):
    raise RuntimeError('use external ask/tell only')
def space(params,kg,fine):
    model=object.__new__(FineSpace if fine else CoarseSpace)
    model.factors=[0,.25,.5]
    model.search_space=ConfigurationSpace(seed=1)
    model.dbms=SimpleNamespace(name='mysql',knob_info={})
    model.target_knobs=sorted(params)
    with tempfile.TemporaryDirectory() as td,contextlib.chdir(td),contextlib.redirect_stdout(io.StringIO()):
        folder='knowledge_collection/mysql/structured_knowledge/'
        model.skill_path=folder+'normal'
        os.makedirs(model.skill_path)
        os.makedirs(folder+'special')
        for k,(l,h,u,b) in params.items():
            lo,hi,z=kg[k]
            info=dict(vartype='integer',unit=None,reset_val=b,min_val=l,max_val=h)
            model.dbms.knob_info[k]=info
            rec=dict(min_value=lo,max_value=hi,suggested_values=z)
            p=KG/'structured_knowledge/special'/(k+'.json')
            special=read(p).get('special_value') if p.exists() and read(p).get('special_knob') else None
            valid=type(special)==int and l<=special<=h and special%u==0 and h>1
            for name,data in [('normal',rec),('special',dict(special_knob=valid,special_value=special//u if valid else None))]:
                with open(folder+name+'/'+k+'.json','w') as f:json.dump(data,f)
        model.define_search_space()
    return model.search_space
def decode(raw,params):
    out={}
    for k,(a,b,u,base) in params.items():
        x=int(raw['special_'+k] if raw.get('control_'+k)=='1' else raw[k])
        assert a<=x<=b
        out[k]=x*u
    for key,other in [('innodb_io_capacity_max','innodb_io_capacity'),('innodb_max_dirty_pages_pct','innodb_max_dirty_pages_pct_lwm')]:
        if key in out or other in out:
            d={'innodb_io_capacity_max':2000,'innodb_io_capacity':200,'innodb_max_dirty_pages_pct':90,'innodb_max_dirty_pages_pct_lwm':10}
            if out.get(key,d[key])<out.get(other,d[other]):
                if key in out:out[key]=out.get(other,d[other])
                else:out[other]=d[key]
    return out
def optimizer(d,params,kg,rows,fine,tmp):
    cs=space(params,kg,fine)
    sc=Scenario(cs,name='fine' if fine else 'coarse',output_directory=tmp,seed=1,deterministic=True,n_trials=101 if fine else 31,use_default_config=not fine)
    init=initial_design.DefaultInitialDesign(sc) if fine else initial_design.LatinHypercubeInitialDesign(sc,n_configs=10,max_ratio=.8)
    kw={'intensifier':intensifier.Intensifier(sc,retries=30)} if fine else {}
    sm=HyperparameterOptimizationFacade(sc,objective,initial_design=init,overwrite=True,logging_level=False,**kw)
    for r in sorted(rows,key=lambda x:-x['throughput']):
        vals={k:str(v) if isinstance(cs[k],CategoricalHyperparameter) else int(v) for k,v in r['raw'].items()}
        cfg=Configuration(cs,values=vals)
        sm.runhistory.add(cfg,-r['throughput'],seed=1)
    return sm
def trials(d,params,kg,rows,measure):
    with tempfile.TemporaryDirectory() as tmp:
        from pathlib import Path
        for fine,end in [(False,30),(True,100)]:
            if len(rows)>end:continue
            sm=optimizer(d,params,kg,rows,fine,Path(tmp))
            for attempt in range(300):
                if len(rows)>end:break
                t=time.time()
                trial=sm.ask()
                raw={k:str(v) for k,v in dict(trial.config).items()}
                actual=decode(raw,params)
                prev=next((r for r in rows if actual==r['config']),None)
                if prev is None:
                    try:prev=measure(actual,raw,'fine' if fine else 'coarse',t)
                    except Rejected as e:
                        with (d/'rejected.jsonl').open('a') as f:f.write(json.dumps(dict(config=actual,reason=str(e)))+'\n')
                        sm.tell(trial,TrialValue(cost=0.0))
                        continue
                    rows.append(prev)
                sm.tell(trial,TrialValue(cost=-prev['throughput']))
            if len(rows)<=end:raise ValueError('SMAC exhausted')
