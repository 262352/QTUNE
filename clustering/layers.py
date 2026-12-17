"""Layer-specific evidence. Only aggregate measurements and anonymous IDs enter the council."""
from knob_info import route

def budget(obs,groups):
    counters=obs['counters']
    n=counters.get('commit_calls',0)
    times={x['id']:x['ps']/1e9 for x in obs.get('rows',[])}
    total=sum(times.values())
    def per(v):return round(v/n,5) if n else None
    return dict(commits=n,commit_ms=counters.get('commit_mean_ms'),sql_ms_per_commit=per(total),
        group_sql_ms_per_commit={g:per(sum(times.get(i,0) for i in keys)) for g,keys in groups.items()},
        row_lock_ms_per_commit=per(counters.get('Innodb_row_lock_time',0)),
        redo_bytes_per_commit=per(counters.get('Innodb_os_log_written',0)),
        physical_reads_per_commit=per(counters.get('Innodb_buffer_pool_reads',0)))

def objectives(bounds,role):
    labels={'query':('query',),'transaction':('transaction',),'global':('global','query+global','transaction+global')}
    return sorted(k for k in bounds if route(k).startswith(labels[role]))

def compare(now,before):
    return {k:round(100*(x/before[k]-1),3) for k,x in now.items()
            if k!='commits' and isinstance(x,(float,int)) and before.get(k)}

def context(obs,groups,history):
    now=budget(obs,groups)
    prior=[h for h in history[:-1] if h['accepted']]
    best=prior[-1] if prior else {}
    return dict(observed=now,reference_round=best.get('round'),
        change_pct=compare(now,best.get('budget',{})),
        tps_change_pct=round(100*(obs['metrics']['tps']/best['metrics']['tps']-1),3) if prior else None)

def merged(reports,tx):
    values={}
    for name,r in {**reports,'transaction':tx}.items():
        for k,v in r['proposal'].items():values.setdefault(k,{})[name]=v
    return dict(candidates=values,conflicts=[k for k,x in values.items() if len(set(x.values()))>1])

def adoption(reports,tx,delta):
    return {name:dict(suggested=r['proposal'],applied={k:v for k,v in r['proposal'].items() if delta.get(k)==v},
                      skipped=[k for k,v in r['proposal'].items() if delta.get(k)!=v],
                      predicted=r.get('prediction')) for name,r in {**reports,'transaction':tx}.items()}
