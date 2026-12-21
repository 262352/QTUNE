"""Store only successful structured replies for the current decision, not inputs."""
import hashlib,json,threading
from core import save,ModelUnavailable
from pathlib import Path
import time
def compact_task(t,short=False):
    if not isinstance(t,dict) or 'phase' not in t:return t
    t=dict(t)
    t['length_limit']='Concise English JSON. Keep each claim short. Use the required schema for this phase.'
    if t['phase'] in ('impact','rank','nominate','refine'):return t
    for key in ('allowed_knobs','contributors_history','blocked','previous_adoption'):
        t.pop(key,None)
    if t.get('measured_config')==t.get('incumbent'):t.pop('measured_config',None)
    elif 'measured_config' in t:
        t['measured_delta']={k:v for k,v in t.pop('measured_config').items() if v!=t['incumbent'][k]}
    if 'io' in t:
        t['io']={k:v for k,v in t['io'].items() if k not in ('start','tails')}
    if t['phase']=='diagnose':
        for k in ('trials_by_knob','losses_by_knob','last_stage_feedback'):
            t.pop(k,None)
        if t['role']=='query':
            for k in ('io','counters','commit_tail','joint_feedback','last_trial'):
                t.pop(k,None)
            t['stage_costs']=t['stage_costs']['query']
        elif t['role'] in ('transaction','concurrency','persistence'):
            t.pop('pages',None)
    if 'incumbent_signals' in t:
        ref=t.pop('incumbent_signals')
        if t['incumbent_round']!=t['measured_round']:
            t['reference_metrics']={k:v for k,v in ref.items() if k in t.get('signals',{}) or any(k==o['metric'] for o in t.get('candidates',{}).values())}
    if 'history' in t:
        rows=t['history']
        t['history']=[r for r in rows[:-8] if r[-1]]+rows[-8:]
    if t['phase']=='discuss':
        # Evidence is shared by all chains from one expert and already in diagnoses.
        def chain(o):
            return {k:v for k,v in o.items() if k in ('expert','proposal','focus','metric','observed','chain','risk','limitation','support','requested','evidence','direction','mechanism','reopened_from')}
        t['candidates']={k:dict(chain(o),other_chains=[chain(x) for x in o.get('other_chains',[])]) for k,o in t['candidates'].items()}
        for k in ('previous_adoption','contributors_history','trials_by_knob','losses_by_knob'):
            t.pop(k,None)
    if short:
        for k in ('hot','top_queries','io','pages','contributors_history','previous_adoption','measured_config'):
            t.pop(k,None)
        if 'peer_plans' in t:
            t['peer_plans']={k:{f:v for f,v in r.items() if f in ('pick','revise','interaction')} for k,r in t['peer_plans'].items()}
    # Identical observations precede role-specific fields to extend provider prefix reuse.
    late=('role','expert','inspect_by_mechanism','own_feedback','signals','queries','query_ids','previous','assigned_peer','assigned_claim',
          'peer_candidates','inspect','tool_result','correction','required_output')
    return {**{k:t[k] for k in sorted(t) if k not in late},**{k:t[k] for k in late if k in t}}

def cached_council(out,i,module,args):
    file=out/'inflight.json'
    record=json.loads(file.read_text()) if file.exists() else {}
    if record.get('round')!=i:
        record={'round':i,'replies':{}}
    cache=record['replies']
    lock=threading.Lock()
    ask=module.ask
    def call(prefix,task):
        key=hashlib.sha256(json.dumps([prefix,task],sort_keys=True).encode()).hexdigest()
        if key in cache:return cache[key]
        data=compact_task(task)
        try:
            response=ask(prefix,data)
        except ModelUnavailable as exc:
            if 'HTTP 405,' not in str(exc):raise
            response=ask(prefix,compact_task(task,True))
        with lock:
            cache[key]=response
            save(file,record)
        return response
    module.ask=call
    try:
        for attempt in range(3):
            try:
                return module.council(*args)
            except ModelUnavailable as exc:
                print('decision checkpoint',i,len(cache),str(exc),flush=True)
                if attempt==2 or any('HTTP '+str(x)+',' in str(exc) for x in (400,401,402,403,404,413,422)):raise
                time.sleep(45*(attempt+1))
    finally:
        module.ask=ask
