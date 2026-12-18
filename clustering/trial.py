"""Run isolated BenchBase TPC-C. No per-query deployment or model training."""
import argparse, fcntl, signal, tempfile, time, os, json, math
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from probe import DIR
from core import ask, STATE, signature, save, ROOT
from feedback import measure, feedback
from resources import snapshot, plan, LOG, SCAN, SMOOTH, SORT, JOIN, TMP, READ, BIN
from council import check, joint, conflicts
from agents import snap
from online import apply,restore,accepts,difference

PREFIX="""You are a MySQL 8.0.46 InnoDB tuning team operating one shared TPC-C configuration.
Output JSON with exactly option (string menu key), focus (string from focus_ids), basis and prediction (each a short English sentence under 24 words). No reasoning trace. Never output SQL. Input is observations only.
Objective: improve measured full-workload throughput subject to the p95 guard. No schema, isolation, durability or SQL changes. A selected trial changes defaults for new benchmark connections. No hint or per-query override. Every option is relative to current incumbent, including after a rejected experiment. Compare measured outcomes with reference, not the new candidate. Distinguish an applied proposal from a skipped one. Treat combined changes as associations. Baseline alone contains no treatment effect. Low call counts yield unknown states. Keep a useful prior configuration unless the tradeoff is credible. Explain uncertainty briefly.
Query optimization notes based on MySQL manual 10.2.1.16, 10.2.1.4, EXPLAIN and InnoDB tuning guidance:
- Physical operators and their inputs matter. Plans are estimates for representative bindings. A const lookup or rows fetched before execution does not imply zero runtime. Check rows examined per call, estimated access and access path. Highly selective primary key lookups generally do not need larger scan or join buffers. Access type ALL alone on tiny tables is weak evidence. A new order transaction may repeat short point queries many times. Consider total time share and latency regression, not just slowest mean latency.
- Filesort means an additional sorting phase, not necessarily disk I/O. sort_buffer_size is allocated as needed. Consider larger values when sort merge passes occur and concurrency permits. An ordered index can remove sorting even with ORDER BY. On small ordered lookups prefer hold over ungrounded buffer increases.
- Hash joins depend on the build side and the join buffer. join_buffer_size does not benefit every nested loop. Prefer actual hash or unindexed join evidence. Large buffers can multiply across joins and sessions. read_buffer_size is not an InnoDB point-read cache. Do not treat all rows examined as physical reads.
- Grouping, DISTINCT and materialization may use internal temporary tables. tmp_table_size affects per-table limits for TempTable in this version, with additional shared limits. A COUNT aggregate alone is weak evidence. Distinguish on-disk temporary tables from filesort merge passes. Zero observed disk tables does not prove no TempTable mmap activity.
- Writes generate undo and redo. Binlog cache is per transaction, separate from InnoDB log buffer. Prefer addressing Binlog_cache_disk_use when present, avoid pushing the binlog cache below its initial value. Check Innodb_log_waits before increasing log buffer. Bytes written alone do not imply log starvation. Consider dirty pages, free pages, physical vs logical reads, CPU and background flushing response before changing LRU scan depth or flushing averaging. Never claim a read miss just from high logical reads.
- Shared object aliases show possible overlap only. Row lock waits depend on actual records and transaction timing. Do not infer a blocker from a shared table. A latency rise across unrelated operations could reflect contention. Higher TPS itself increases statements and bytes, compare per-call effects. Statement time shares do not sum to transaction latency under concurrency.
Local role: focus on a regression or high share query in your cluster. Pick one supported proposal or hold. State the expected measurable effect or null result. Global role: reconcile proposals and actual regressions with logging, flushing, lock and capacity telemetry. Pick one feasible untested trial. The benchmark requires exploration even if all options lack strong evidence. Prefer one interpretable change; do not promise improvement. Global focus is a cluster. Local focus is an anonymous query id. Measurements list state, percent change in latency (positive means slower), mean milliseconds, share of SQL time, examined per call, sort merges and temporary disk tables in that order.
"""

def choose(prefix,role,focus,data,options):
    payload={'role':role,'focus_ids':sorted(focus),'options':options,'signals':data}
    for n in range(3):
        r=ask(prefix,payload)
        if r.get('option') in list(options) and r.get('focus') in focus and all(isinstance(r.get(k),str) and r[k].strip() for k in ('basis','prediction')):
            return {k:r[k] for k in ('option','focus','basis','prediction')}
        payload['retry']='Use exact focus_ids and option key strings.'
    raise RuntimeError('Invalid DeepSeek menu selection')

def mapping(data,rows):
    idx={tuple(r['signature']):q for q,r in data['rows'].items()}
    ids={r['id']:idx.get(signature(r['sql']),'unknown') for r in rows}
    groups={f'C{i}':[k for k,q in ids.items() if q in g] for i,g in enumerate(data['groups'],1)}
    groups['other']=[k for k,q in ids.items() if q=='unknown']
    return ids,{k:v for k,v in groups.items() if v}

def profile(data,ids):
    aliases={}
    result={}
    for i,q in sorted(ids.items()):
        if q=='unknown':continue
        r=data['rows'][q]; v=r['variants'][0]
        result[i]=[q,[k[2:] for k in r['wl'] if k.startswith('1:')],
            [[aliases.setdefault(t['table'],len(aliases)),t['method'],t['rows'],len(t['columns'])] for t in v['access']],
            r['stat'].get('width')]
    return PREFIX+'\nFixed plan index [template,ordered subtrees,[object alias,access,rows,column count],table width]: '+json.dumps(result,sort_keys=True,separators=(',',':'))

def options(keys,s,history):
    bounds=plan(s); base=s['current']; first=history[0]['config']
    result={'hold':{}}
    for k in sorted(keys):
        count=0
        for scale in (1.5,.75,1.25,2,1.75,.875,1.125,2.5,3,4,.625):
            v=snap(k,base[k]*scale,bounds)
            if v<first[k]*(1 if k==BIN else .5) or v>first[k]*4:continue
            delta={k:v}
            if v==base[k] or delta in result.values() or any(h['config']==base|delta for h in history):continue
            try:check(s,delta)
            except ValueError:continue
            result['a'+str(len(result))]=delta
            count+=1
            if count>=2:break
    return result

def council(data,groups,ids,prefix,stats,s,history,obs,prev,extend=None):
    base=s['current']; budget=plan(s)
    recent=[(h['trial'],h['metrics'],h['accepted']) for h in history[-2:]]
    def local(item):
        name,members=item
        metrics={}; keys=set()
        for k in members:
            t=stats[k]; q=ids[k]
            ops=' '.join(data['rows'].get(q,{}).get('wl',{}))
            if 'sort' in ops or t['sort_merges']:keys.add(SORT)
            if 'join' in ops:keys.add(JOIN)
            if 'aggregate' in ops or 'materialize' in ops or t['tmp_disk']:keys.add(TMP)
            if 'table_scan' in ops:keys.add(READ)
            if any(x in ops for x in ('update','insert','delete')):keys.add(BIN)
            metrics[k]=[t['state'],t['change_pct'],round(t['mean_ms'] or 0,4),t['time_fraction'],
                        round(t['examined']/max(t['calls'],1),2),t['sort_merges'],t['tmp_disk']]
        opts=options(keys,s,history)
        signals=dict(current={k:base[k] for k in sorted(keys)},queries=metrics,recent=recent,
                     prior_proposal=prev.get(name),bin_spills=obs['counters'].get('Binlog_cache_disk_use'))
        verdict=choose(prefix,'local '+name,members,signals,opts)
        return name,dict(decision=verdict,proposal=opts[verdict['option']],queries=members,
            priority=round(sum(stats[k]['priority'] for k in members),5),
            slower=[k for k in members if stats[k]['state']=='slower'])
    with ThreadPoolExecutor(max_workers=4) as p:
        reports=dict(p.map(local,groups.items()))
    choices,rejected=joint(reports,s,history)
    choices.pop('hold')
    for d in list(options({LOG,SCAN,SMOOTH,BIN},s,history).values())[1:]:
        if not any(o['changes']==d for o in choices.values()):
            choices['g'+str(len(choices))]=dict(changes=d,support=['system'])
    if extend:
        extend(choices,s,history)
    if not choices:
        # Once single moves are exhausted, recombine measured, p95-compatible moves.
        from itertools import combinations
        ranked=sorted(history[1:],key=lambda h:-h['metrics']['tps'])
        for x,y in combinations(ranked,2):
            a,b=x['trial'],y['trial']
            if len(a)!=1 or len(b)!=1 or a.keys() & b.keys():continue
            if any(t['metrics']['p95']>1.05*t['reference']['p95'] for t in (x,y)):continue
            d={k:v for k,v in (a|b).items() if v!=base[k]}
            if not d or any(h['config']==base|d for h in history):continue
            if any(o['changes']==d for o in choices.values()):continue
            try:check(s,d)
            except ValueError:continue
            choices['pair'+str(len(choices))]=dict(changes=d,support=['joint-exploration'])
            if len(choices)>=6:break
    if not choices:
        # Fine steps stay in the original guardrails even if no pair qualifies.
        for k in [SCAN,SMOOTH]:
            for m in range(90,111):
                d={k:round(history[0]['config'][k]*m/100)}
                if any(h['config']==base|d for h in history):continue
                try:check(s,d)
                except ValueError:continue
                choices['fine'+str(len(choices))]=dict(changes=d,support=['fine-step'])
                if len(choices)>=6:break
    if not choices:raise RuntimeError('Exhausted safe candidate set')
    view={k:{a:b for a,b in v.items() if a!='queries'} for k,v in reports.items()}
    signals=dict(experts=view,conflicts=conflicts(reports),current=base,recent=recent,
        counters=obs['counters'],cores=obs['avg_container_cores'],cpu_limit=s['system']['cpus'],
        pages={k:v for k,v in s['status'].items() if 'pages' in k},max_connections=s['connections'],
        memory_growth=budget['memory_growth'],temp_reserve=budget['temp_reserve_per_volume'])
    if extend:
        signals['static_incumbent']=history[s['best_round']]['static']
        signals['recent_static']=[h['static'] for h in history[-2:]]
        signals['objective']='MAXIMIZE measured TPC-C TPS. P95 reported only.'
    verdict=choose(prefix,'global',list(groups),signals,{k:v['changes'] for k,v in choices.items()})
    return dict(reports=reports,signals=signals,options=choices,rejected=rejected,decision=verdict,
                selected=choices[verdict['option']]['changes'])

def usage(start):
    rows=[json.loads(x) for x in (STATE/'api-usage.jsonl').read_text().splitlines() if x.strip()]
    rows=[r for r in rows if r['timestamp']>=start]
    phases={}
    for r in rows:
        v=phases.setdefault(r.get('phase') or 'other',dict(calls=0,hit=0,miss=0,completion=0))
        v['calls']+=1
        for k,f in [('hit','prompt_cache_hit_tokens'),('miss','prompt_cache_miss_tokens'),('completion','completion_tokens')]:
            v[k]+=r['usage'].get(f,0)
    rows=[r['usage'] for r in rows]
    a={k:sum(r.get(k,0) for r in rows) for k in ('prompt_tokens','completion_tokens','prompt_cache_hit_tokens','prompt_cache_miss_tokens')}
    return dict(a,phases=phases,calls=len(rows),hit_pct=round(100*a['prompt_cache_hit_tokens']/max(1,a['prompt_tokens']),2))

def run(args):
    start=time.time()
    out=Path(args.resume).resolve() if args.resume else Path(tempfile.mkdtemp(dir=STATE,prefix='wl50-'))
    print(out,flush=True)
    original=snapshot()['current']
    src=json.loads((DIR/'adaptive.json').read_text())['sets']['tpcc']
    target=original;best=None;history=[];prev={}
    os.environ.update(QTUNE_FAST='1',QTUNE_USAGE='1')
    if args.resume:
        def read(name):return json.loads((out/name).read_text())
        if out.parent!=STATE.resolve() or read('original.json')!=original:raise RuntimeError('Restore before resuming')
        history=read('history.json')
        src=read('input.json')
        last=history[-1];j=last['round']
        if j>=args.rounds:raise ValueError('Budget already reached')
        best=read(str(next(x['round'] for x in reversed(history) if x['accepted']))+'-measurement.json')
        ids,groups=mapping(src,read('0-measurement.json')['rows'])
        prefix=profile(src,ids)
        start=(out/'original.json').stat().st_mtime
        if 'next' not in last:
            obs=read(f'{j}-measurement.json')
            s=snapshot();s['current']=best['config']
            result=council(src,groups,ids,prefix,read(f'{j}-feedback.json'),s,history,obs,{})
            save(out/f'{j}-decision.json',result)
            last.update(next=result['selected'],api=usage(start+last['measured_elapsed']-1),seconds=round(time.time()-start-(history[j-1]['measured_elapsed'] if j else 0),3))
            save(out/'history.json',history)
        result=read(f'{j}-decision.json')
        prev={k:dict(suggested=v['proposal'],applied=bool(v['proposal']) and v['proposal'].items()<=last['next'].items()) for k,v in result['reports'].items()}
        target=best['config']|last['next']
    else:
        save(out/'input.json',src);save(out/'original.json',original)
    for i in range(len(history),args.rounds+1):
        tick=time.time();owned={}
        save(out/'pending.json',dict(round=i,config=target))
        try:
            apply(original,target,owned)
            obs=measure(str(ROOT/'bench.py'),args.seconds,out/f'{i}.txt')
            save(out/f'{i}-measurement.json',obs)
        finally:restore(original,owned)
        ref=best or obs
        if i==0:
            ids,groups=mapping(src,obs['rows'])
            prefix=profile(src,ids);save(out/'groups.json',dict(ids=ids,groups=groups))
            print('mapping',len(ids),[(g,len(m)) for g,m in groups.items()],flush=True)
        stats=feedback(obs['rows'],ref['rows'] if i else [])
        if not set(ids)<=stats.keys():raise RuntimeError('Missing template')
        accepted=not i or accepts(obs['metrics'],ref['metrics'])
        if accepted:best=obs
        h=dict(round=i,config=target,metrics=obs['metrics'],trial=difference(ref['config'],target),
            accepted=accepted,reference=ref['metrics'],benchmark_seconds=obs['wall_seconds'],
            best=best['metrics'],measured_elapsed=time.time()-start)
        history.append(h)
        save(out/'history.json',history)
        save(out/f'{i}-feedback.json',stats)
        if i<args.rounds:
            s=snapshot()
            if s['current']!=original:raise RuntimeError('Unexpected config change')
            s['current']=best['config']
            result=council(src,groups,ids,prefix,stats,s,history,obs,prev)
            prev={k:dict(suggested=v['proposal'],applied=bool(v['proposal']) and v['proposal'].items()<=result['selected'].items()) for k,v in result['reports'].items()}
            target=best['config']|result['selected']
            save(out/f'{i}-decision.json',result)
            h.update(next=result['selected'])
        h.update(seconds=round(time.time()-tick,3),api=usage(tick))
        save(out/'history.json',history)
        summary=dict(total_seconds=round(time.time()-start,2),completed=i,baseline=history[0]['metrics'],
             best=best['metrics'],changes=difference(original,best['config']),restored=snapshot()['current']==original,api=usage(start))
        save(out/'summary.json',summary)
        print(i,h['metrics'],accepted,h.get('next'),h['seconds'],summary['api']['hit_pct'],flush=True)

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--run-tpcc',action='store_true',required=True)
    p.add_argument('--rounds',type=int,default=50)
    p.add_argument('--seconds',type=int,default=30)
    p.add_argument('--resume')
    args=p.parse_args()
    if not 1<=args.rounds<=50 or args.seconds<10:p.error('invalid budget')
    def stop(*a):raise KeyboardInterrupt
    signal.signal(signal.SIGTERM,stop)
    with (STATE/'online.lock').open('w') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        run(args)
