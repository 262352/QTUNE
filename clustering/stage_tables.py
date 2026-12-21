"""Local opportunity tables and measured responses. No per-knob causal credit."""
from collections import Counter
from itertools import combinations
from knob_info import route
from opportunities import choose

LAYERS=('query','transaction','resource')
def scope(name):
    if name in ('concurrency','persistence'):return 'transaction'
    return name if name in LAYERS else 'query'

def tables(reports,pool):
    out={k:[] for k in LAYERS}
    by_config={tuple(sorted(p['proposal'].items())):k for k,p in pool.items()}
    for name,report in reports.items():
        rows=out[scope(name)]
        for x in report['opportunities']:
            key=by_config[tuple(sorted(x['proposal'].items()))]
            rows.append(dict(id=key,expert=name,focus=x['focus'],settings=x['proposal'],
                metric=x['metric'],observed=x['observed'],expected=x.get('direction','unknown'),
                evidence=x['evidence'],why=x['prediction'],risk=x['risk'],
                mechanism=x.get('mechanism') or pool[key]['mechanisms']))
        if not report['opportunities']:
            rows.append(dict(id=None,expert=name,reason=report.get('blocked') or 'no feasible change'))
    return out

def routes(bounds,base,history,role):
    used=Counter(k for row in history for k in row.get('trial',{}))
    submitted=Counter(k for row in history for k in row.get('proposed_keys',[]))
    wanted='global' if role=='resource' else role
    groups={}
    for k,(lo,hi,step) in bounds.items():
        if hi<=lo:continue
        layer,_,family=route(k).partition('/')
        if not family:layer,family='query+transaction+global','other'
        if wanted not in layer.split('+'):continue
        groups.setdefault(family,[]).append(k)
    return {family:sorted(keys,key=lambda k:(used[k],submitted[k],k)) for family,keys in groups.items()}

def observed_change(old,new,direction='unknown'):
    if old is None or new is None:return dict(status='unobserved',before=old,after=new)
    change=round(100*(new/old-1),4) if old else None
    trend='up' if new>old else 'down' if new<old else 'flat'
    status='unscored'
    if trend=='flat':status='flat'
    elif direction in ('up','down'):status='aligned' if trend==direction else 'opposite'
    return dict(status=status,before=old,after=new,change_pct=change,trend=trend)

def feedback(rows,picks,ref,now,applied):
    result={}
    for layer,items in rows.items():
        checks=[]
        for r in items:
            if not r['id'] or r['id'] not in picks:continue
            k=r['metric']
            checks.append(dict(expert=r['expert'],id=r['id'],metric=k,expected=r['expected'],
                tested={a:applied[a] for a in r['settings']},revised=any(applied[a]!=b for a,b in r['settings'].items()),
                **observed_change(ref.get(k),now.get(k),r['expected'])))
        result[layer]=checks
    return result

def stage_costs(ref,now):
    return {group:{k:observed_change(ref.get(k),now.get(k)) for k in names if k in now or k in ref}
            for group,names in {
                'query':['sql_ms_per_commit']+[k for k in sorted(now) if k.endswith('.sql_ms_per_commit')],
                'transaction':['commit_ms','row_lock_ms_per_commit','commit.p99_upper_ms','io.files.innodb_log_file.writes_per_commit'],
                'resource':['physical_reads_per_commit','io.pages_flushed_per_s','io.checkpoint_fraction','io.dirty_fraction']
            }.items()}

def cross_plans(rows,pool,base,seen,check):
    # Each pair of layers contributes a bounded set of new, validated combinations.
    # All single proposals and all peer plans enter the election separately.
    groups={k:list(dict.fromkeys(r['id'] for r in v if r['id'])) for k,v in rows.items()}
    rejected=Counter()
    plans=[]
    for a,b in combinations(LAYERS,2):
        matches=[]
        for x in groups[a]:
            for y in groups[b]:
                if x==y:continue
                left,right=pool[x]['proposal'],pool[y]['proposal']
                if set(left)<=set(right) or set(right)<=set(left):continue
                try:cfg=choose([x,y],pool,base,seen,check)
                except ValueError as exc:
                    rejected[str(exc)]+=1
                    continue
                matches.append(([x,y],cfg))
        if matches:
            # Use opportunity order within each table and keep alternatives in the vote.
            plans.append(matches[0])
    for pair,existing in list(plans):
        represented={scope(pool[k]['support'][0]) for k in pair}
        if len(represented)!=2:continue
        remaining=next(iter(set(LAYERS)-represented))
        for z in groups[remaining]:
            if z in pair or set(pool[z]['proposal'])<=set(existing):continue
            try:cfg=choose(pair+[z],pool,base,seen,check)
            except ValueError as exc:
                rejected[str(exc)]+=1
                continue
            plans.append((pair+[z],cfg))
            break
    return plans,dict(rejected)

def reserve(reports):
    """Retain one round of validated proposals for rechecking on the SAME incumbent."""
    return {name:r['opportunities'] for name,r in reports.items() if r['opportunities']}

def recover(history,ref,reports,seen,validate):
    """Only reopen unmeasured alternatives after all independent proposals failed."""
    if any(v['opportunities'] for v in reports.values()):return []
    restored=[]
    base=ref['config']|ref['static']
    for row in reversed(history[:-1]):
        if row.get('proposal_reference')!=ref['round']:continue
        for name,items in row.get('reserve',{}).items():
            if name not in reports or reports[name]['opportunities']:continue
            for x in items:
                if x['metric'] not in ref['signals']:continue
                cfg=base|x['proposal']
                if tuple(sorted(cfg.items())) in seen:continue
                try:validate(cfg)
                except ValueError:continue
                if any(o['proposal']==x['proposal'] for o in reports[name]['opportunities']):continue
                restored.append([name,row['round']])
                opportunity=dict(x,reopened_from=row['round'],limitation='Earlier hypothesis. Recheck on incumbent.',
                    observed=ref['signals'][x['metric']])
                reports[name]['opportunities'].append(opportunity)
                reports[name]['blocked']=None
                if len(reports[name]['opportunities'])==1:reports[name].update(opportunity)
    return restored
