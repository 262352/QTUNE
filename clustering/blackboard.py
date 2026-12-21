"""Four peers share an append-only board. Only peers can author joint plans."""
from concurrent.futures import ThreadPoolExecutor
from collections import Counter
import random
from ballot import tally
from opportunities import choose,signature
from impact import dag
from core import ModelUnavailable

ROLES=('query','concurrency','persistence','resource')
RULES="""
Use phase-specific JSON. Optimize measured workload TPS relative to incumbent.
Query: examine EVERY cluster separately. Return coverage mapping each cluster ID to a concise local opportunity, handoff or reason for no action. Group common actions, keep competing alternatives. Use exact digest or cluster and matching signal.
Concurrency: examine lock waits, scheduling, hot writes, holding time and contention. Shared access alone is not lock evidence.
Persistence: examine commit latency, redo generation, write granularity, batching, log and checkpoint coordination with unchanged durability.
Resource: shared cache, compute, memory budgets, background work and storage service. Any role may suggest any executable knob.
nominate: read all proposals. Return {"preferred":["ID","ID"],"alternative":"ID","why":"evidence"}. Identify up to two promising distinct mechanisms plus an overlooked alternative. No preference for bundle size.
refine: respond to each seed. Return {"reviews":[{"branch":"B1","action":"support|extend|revise|challenge","pick":["ID"],"revise":{},"reason":"evidence, interaction or objection"}]}. Each pick is a COMPLETE proposed set of proposal IDs, including any retained seed. Draw freely from the whole pool. Can replace a seed or challenge with empty pick. Only revise picked settings with absolute integers. Consider complementary changes and adverse interactions, including prior measured contrasts. Keep viable alternatives.
rank: compare complete plans using reviews and measurements. Check disputed changes against alternatives without them. A rejected bundle alone does not disprove its parts. Rank all plan IDs exactly once by expected net TPS. No size preference. Return {"ranking":["P1","P2"],"why":"address strongest objection","paths":[{"knobs":["key in first plan"],"mechanism":"effect","condition":"when","metrics":[["observed signal key","down"]],"tps":"up","why":"impact"}]}. Optional paths for your top plan may use up/down. Incomplete explanations never block exploration.
"""

def ids(xs,pool):
    return list(dict.fromkeys(k for k in xs if isinstance(k,str) and k in pool)) if isinstance(xs,list) else []

def seeds(pool,votes,seed):
    order=list(pool)
    random.Random(seed).shuffle(order)
    counts=Counter()
    extra=Counter()
    for v in votes.values():
        counts.update(ids(v.get('preferred'),pool)[:2])
        extra.update(ids([v.get('alternative')],pool))
    chosen=[]
    used=set()
    for _ in range(2):
        possible=[k for k in order if counts[k] and not used.intersection(pool[k]['mechanisms'])]
        if not possible:break
        k=max(possible,key=counts.get)
        chosen.append(k)
        used.update(pool[k]['mechanisms'])
    rest=[k for k in order if k not in chosen]
    if rest:
        chosen.append(max(rest,key=lambda k:(not used.intersection(pool[k]['mechanisms']),
            extra[k],-pool[k]['prior_trials'],counts[k])))
    return {f'B{i}':k for i,k in enumerate(chosen,1)}

def assemble(pool,branches,replies,base,seen,check,seed):
    options={}
    notes=[]
    def add(picks,cfg,expert,branch):
        opt=options.setdefault(signature(cfg),dict(settings=cfg,sources=[],authors=[]))
        if picks not in opt['sources']:opt['sources'].append(picks)
        opt['authors'].append([expert,branch])
    for k,v in pool.items():add([k],v['proposal'],v['support'][0],None)
    for name,reply in replies.items():
        items=reply.get('reviews')
        if not isinstance(items,list):continue
        for item in items:
            if not isinstance(item,dict):continue
            b=item.get('branch')
            if not isinstance(b,str) or b not in branches:continue
            pick=item.get('pick')
            note=dict(expert=name,branch=b,target=branches[b],action=str(item.get('action'))[:16],
                      reason=str(item.get('reason',''))[:400],pick=pick)
            notes.append(note)
            if not pick:continue
            try:
                cfg=choose(pick,pool,base,seen,check,item.get('revise'))
            except ValueError as e:
                note['error']=str(e)
                continue
            add(pick,cfg,name,b)
            note['settings']=cfg
    keys=sorted(options)
    random.Random(seed).shuffle(keys)
    plans={f'P{i}':options[k] for i,k in enumerate(keys,1)}
    lookup={signature(v['settings']):k for k,v in plans.items()}
    for n in notes:
        if 'settings' in n:n['plan']=lookup[signature(n.pop('settings'))]
    return plans,notes

def discuss(ask,prefix,shared,base,seen,check,reference):
    pool=shared['candidates']
    if not pool:
        return {},dict(pick=[],proposal={},stopped='no valid independent proposal'),{},{},{},{}
    seed=shared['measured_round']
    signals=shared['signals_for_review']
    board=dict(incumbent=base,incumbent_tps=shared['incumbent_tps'],measured=shared['measured'],
        costs=shared['transaction_budget'],history=shared['history'],signals=signals,
        reference={k:reference[k] for k in signals if k in reference},
        memory_growth=shared['memory_growth_bytes'],pool_chunk=shared['pool_chunk'],
        tables=shared['opportunity_tables'],conflicts=shared['conflicts'],
        hot_objects=shared.get('hot',{}),clients=shared['clients'],
        candidates={k:{f:v[f] for f in ('proposal','focus','metric','observed','direction','evidence',
           'prediction','risk','limitation','prior_trials','prior_losses') if f in v} for k,v in pool.items()})
    def parallel(phase):
        def call(name):
            task=dict(board,phase=phase,role=name,expert=name)
            if phase=='rank':
                task['consider_order']=list(plans)
                random.Random(str(seed)+name).shuffle(task['consider_order'])
            for _ in range(2):
                try:r=ask(prefix,task)
                except ModelUnavailable:return name,{}
                if phase!='rank' or (isinstance(r.get('ranking'),list) and
                    len(r['ranking'])==len(plans) and len(ids(r['ranking'],plans))==len(plans)):
                    return name,r
                task['correction']=list(plans)
            return name,{}
        with ThreadPoolExecutor(max_workers=4) as ex:return dict(ex.map(call,ROLES))
    nominations=parallel('nominate')
    branches=seeds(pool,nominations,seed)
    board.update(branches=branches,nominations=nominations)
    reviews=parallel('refine')
    plans,notes=assemble(pool,branches,reviews,base,seen,check,seed)
    board.update(reviews=notes,plans={k:dict(settings=v['settings'],sources=v['sources']) for k,v in plans.items()})
    answers=parallel('rank')
    votes={n:r['ranking'] for n,r in answers.items() if r}
    if len(votes)<2:raise ModelUnavailable('insufficient complete board rankings')
    win,scores=tally(plans,votes,seed)
    cfg=plans[win]['settings']
    picked=sorted({k for group in plans[win]['sources'] for k in group})
    supporters={n:r for n,r in answers.items() if r and r['ranking'][0]==win}
    impact,chain=dag(cfg,supporters,signals,reference)
    decision=dict(pick=picked,proposal=cfg,stage1=cfg,chain=chain,
                  comparison=[r.get('why','') for r in supporters.values()])
    election=dict(branches=branches,nominations=nominations,notes=notes,plans=plans,
                  ballots=votes,winner=win,scores=scores,method='balanced_borda',seed=seed)
    nodes={k:dict(kind='proposal',settings=v['proposal'],evidence=v['evidence']) for k,v in pool.items()}
    edges=[]
    for k,v in plans.items():
        nodes[k]=dict(kind='plan',settings=v['settings'])
        for src in v['sources']:
            edges.extend([x,'informs',k] for x in src)
    for i,n in enumerate(notes):
        key='review'+str(i)
        nodes[key]=dict(kind='review',**n)
        edges.append([key,n['action'],n['target']])
        if 'plan' in n:edges.append([key,'suggests',n['plan']])
    nodes['final']=dict(kind='decision',settings=cfg)
    edges.append([win,'elected','final'])
    return election,decision,reviews,impact,answers,dict(nodes=nodes,edges=edges)
