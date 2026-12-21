import round_store
"""Up to 50-round shared-configuration experiment, one restart per measured condition."""
from formal import *
import cooperate
from checkpoint import cached_council
from knob_info import render
from layers import budget
from opportunities import outcomes
from opportunity_io import capture,diff
from cooperate import collect_signals
from cooperate import limits,current,check,prompt,council,EXTRA
from interaction import build
from resources import POOL,REDO,IO,IOM
import sys,zipfile
from core import workload

DB='tpcc'
collector=workload

def commit_counters():
    return [int(v) for v in sql(f"SELECT COALESCE(SUM(COUNT_STAR),0), COALESCE(SUM(SUM_TIMER_WAIT),0) FROM performance_schema.events_statements_summary_by_digest WHERE schema_name='{DB}' AND digest_text LIKE 'COMMIT%'")[0]]

def measured_round(out,i):
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        work=Path(tmp)
        try:
            subprocess.run([sys.executable,str(BENCH),'30',str(work/'warm.txt')],check=True,timeout=210)

            start_io=capture(DB)
            before=commit_counters()
            obs=measure(str(BENCH),120,work/f'{i}.txt',collector)
            n,ps=[a-b for a,b in zip(commit_counters(),before)]
            obs['io']=diff(start_io,capture(DB),obs['rows'])
            if n>0 and ps>=0:
                obs['counters'].update(commit_calls=n,commit_mean_ms=round(ps/n/1e9,4))
        except BaseException:
            with (out/'benchmark-errors.log').open('ab') as log:
                for p in work.glob('*.log'):log.write(p.read_bytes())
            raise
        with zipfile.ZipFile(out/'benchbase-raw.zip','a',zipfile.ZIP_DEFLATED) as z:
            z.write(work/f'{i}.log',out.name+f'/{i}.log')
        return obs

def verify_trial(target):
    v=dict(sql('show global variables'))
    req=json.loads((DT/'baseline_preflight.json').read_text())['required_values']
    for k,x in req.items():
        if k not in (POOL,REDO) and v[k].lower()!=str(x).lower():raise RuntimeError('Durability mismatch '+k)
    if snapshot()['status']['Threads_connected']!=1:raise RuntimeError('MySQL not isolated')
    actual=snapshot()['current']|current()
    if actual!=target:raise RuntimeError('MySQL adjusted '+str(difference(target,actual)))

def deploy(out,i,b,target,bounds,s):
    check(target,bounds,s)
    if snapshot()['status']['Threads_connected']!=1:raise RuntimeError('Unexpected client')
    tmp=NEW.with_suffix('.staged-'+out.name)
    with tmp.open('x') as f:
        f.write(render(difference(b,target),target))
    tmp.chmod(0o644);tmp.replace(NEW)
    restart(out,i)
    verify_trial(target)

def execute(out,start,rounds,resume=False):
    def read(name):return round_store.read(out,name)
    os.environ['QTUNE_TRACE']=str(out)
    api_start=read('protocol.json')['started']
    restart(out,'baseline')
    original=snapshot()
    verify(out)
    base=original['current']|current()
    bounds=limits(original,base)
    check(base,bounds,original)
    history=[];prev={};best=None;best_round=0;target=base
    if resume:
        saved=read('baseline_config.json')
        if saved['config']!=base:raise RuntimeError('baseline mismatch')
        # Keep original catalog. check() re-evaluates joint resource limits before deployment.
        bounds=saved['bounds']
        src=read('input.json')
        mapping=read('groups.json')
        ids,groups=mapping['ids'],mapping['groups']
        prefix=(out/'shared-prompt.txt').read_text()
        history=read('history.json')
        h=history[-1]
        best_round=max(history,key=lambda x:x['metrics']['tps'])['round']
        best=read(f'{best_round}-measurement.json')
        if h['round']:prev=read(str(h['round']-1)+'-decision.json')['adoption']
        if h.get('next'):
            target=best['config']|best['static']|h['next']
        else:
            target=h['config']|h['static']
            if target!=base:deploy(out,'resume',base,target,bounds,original)
            verify_trial(target)
        print('resume from',h['round'],'best',best_round,flush=True)
    else:
        save(out/'baseline_config.json',dict(config=base,bounds=bounds,system=original['system']))
        if DB=='qttwitter':
            from twitter_input import profile
            src=profile()
        else:
            from attribution import tpcc_profile
            src=tpcc_profile()
            print('live templates',len(src['rows']),'clusters',len(src['groups']),flush=True)
        save(out/'input.json',src)
    first=(h['round']+int(bool(h.get('next')))) if resume else 0
    base_tps=history[0]['metrics']['tps'] if history else None
    for i in range(first,rounds+1):
        tick=time.time()
        if resume and i==len(history)-1:
            obs=read(f'{i}-measurement.json')
            stats=read(f'{i}-feedback.json')
            print('reuse verified observation',i,flush=True)
        else:
            save(out/'pending.json',dict(round=i,config=target))
            if i:deploy(out,i,base,target,bounds,original)
            verify_trial(target)

            obs=measured_round(out,i)
            obs['static']=current()
            verify_trial(target)
            obs['pages']={k:v for k,v in snapshot()['status'].items() if 'pages' in k}
            obs['tpcc_bytes']=int(sql(f"select sum(data_length+index_length) from information_schema.tables where table_schema='{DB}'")[0][0])
            round_store.put(out,f'{i}-measurement.json',obs)
            ref=best or obs
            if i==0:
                ids,groups=trial.mapping(src,obs['rows'])
                save(out/'groups.json',dict(ids=ids,groups=groups))
                prefix=prompt(src,ids,groups,bounds)
                if DB=='qttwitter':
                    if set(ids.values())!=set(src['rows']):raise ValueError('Incomplete Twitter baseline coverage')
                    prefix=prefix.replace('TPC-C','BenchBase Twitter').replace('A new order transaction may repeat short point queries many times.', 'GetUserTweets accounts for 90% of calls. The mix is 99% reads, 1% inserts. Check repeated indexed lookups and IN-list access. Avoid increasing already underutilized buffers.')
                    print('Twitter coverage',len(ids),src['groups'],flush=True)
                (out/'shared-prompt.txt').write_text(prefix)
            stats=feedback(obs['rows'],ref['rows'] if i else [])
            for k in ids:
                if k not in stats:stats[k]=feedback([],[dict(id=k,calls=0,ps=0)])[k]
            accepted=not i or obs['metrics']['tps']>ref['metrics']['tps']
            if accepted:best=obs;best_round=i
            h=dict(round=i,budget=budget(obs,groups),config=obs['config'],static=obs['static'],metrics=obs['metrics'],
                trial=difference(ref['config']|ref['static'],target),accepted=accepted,reference=ref['metrics'],
                benchmark_seconds=obs['wall_seconds'],best=best['metrics'],measured_elapsed=time.time()-start)
            h['signals']=collect_signals(obs,groups)
            h['tps_gain_pct']=round(100*(obs['metrics']['tps']/base_tps-1),4) if i else 0
            if not i:base_tps=obs['metrics']['tps']
            h['best_gain_pct']=round(100*(best['metrics']['tps']/base_tps-1),4)
            history.append(h)
            h['outcome']=[x for x in outcomes(history) if x['round']==i]
            if i:round_store.link_outcome(out,i,h)
            round_store.put(out,f'{i}-feedback.json',stats)
            save(out/'history.json',history)
        summary=dict(completed=i,best_round=best_round,objective='maximize TPS',total_seconds=time.time()-start,
            best_gain_pct=h['best_gain_pct'],best=best['metrics'],best_config=best['config']|best['static'],baseline=history[0]['metrics'],api=trial.usage(api_start))
        save(out/'summary.json',summary)
        from summarize_trial import report
        try:report(out)
        except (OSError,KeyError,ValueError) as exc:print('CSV report failed',exc,flush=True)
        print('measured',i,obs['metrics'],'best',best_round,flush=True)
        if i<rounds:
            s=snapshot()
            s['io_limits']=original['io_limits']
            s.update({k:original[k] for k in ('current','pool_chunk','pool_step','baseline_config')})
            result=cached_council(out,i,cooperate,(src,ids,groups,stats,obs,s,bounds,prefix,history,prev))
            delta=result['selected']
            round_store.put(out,f'{i}-decision.json',result)
            if not delta:
                save(out/'summary.json',dict(summary,stop_reason=result['decision']['stopped'],api=trial.usage(api_start)))
                break
            prev=result['adoption']
            target=best['config']|best['static']|delta
            check(target,bounds,original)
            h['next']=delta
            h['evidence']={k:v['evidence'][:50] if v else 'invalid' for k,v in result['diagnoses'].items()}
        h.update(seconds=round(time.time()-tick,2),api=trial.usage(tick))
        save(out/'history.json',history)
        save(out/'summary.json',dict(completed=i,best_round=best_round,objective='maximize TPS',total_seconds=time.time()-start,
            best_gain_pct=h['best_gain_pct'],best=best['metrics'],best_config=best['config']|best['static'],baseline=history[0]['metrics'],api=trial.usage(api_start)))

def check_rounds(rounds):
    if not 1<=rounds<=50:raise ValueError("round limit")

def run(twitter=False,rounds=10,resume=None):
    check_rounds(rounds)
    global DB,collector
    config=XML
    if twitter:
        from twitter_input import CFG,SF,workload as tw_workload
        DB='qttwitter';collector=tw_workload;config=CFG
    os.environ.update(QTUNE_FAST='1',QTUNE_USAGE='1',TPCC_CONFIG=str(XML),
        QTUNE_BENCHMARK='twitter' if twitter else 'tpcc',QTUNE_BENCH_CONFIG=str(config))
    doc=ET.parse(config)
    for k,v in [('terminals','10'),('scalefactor',str(SF) if twitter else '20'),('isolation','TRANSACTION_REPEATABLE_READ'),('works/work/weights','1,1,7,90,1' if twitter else '45,43,4,4,4'),('works/work/rate','unlimited')]:
        if doc.findtext(k)!=v:raise ValueError(k)
    if NEW.exists() or HELD.exists() or not OLD.is_file() or OLD.is_symlink():raise RuntimeError('Check MySQL fragment state')
    if int(sql('select count(*) from performance_schema.persisted_variables')[0][0]):raise RuntimeError('Persisted globals')
    if resume:
        out=Path(resume).resolve()
        if twitter or out.parent!=STATE or not out.name.startswith('tpcc-pool-'):raise ValueError('TPC-C checkpoint required')
        def read(name):return round_store.read(out,name)
        prot=read('protocol.json')
        history=read('history.json')
        if prot['workload']!='tpcc' or prot['rounds']!=rounds or prot['xml_sha256']!=hashlib.sha256(config.read_bytes()).hexdigest():raise ValueError('protocol mismatch')
        if history[-1]['round']>=rounds or [r['round'] for r in history]!=list(range(len(history))):raise ValueError('invalid or complete history')
        if not read('restored.json')['restored'] or OLD.read_bytes()!=(out/'before.cnf').read_bytes():raise ValueError('original fragment mismatch')
        before=snapshot()['current']|current()
        if before!=read('original.json'):raise ValueError('original config mismatch')
        verify(out)
        from audit_trial import audit
        audit(out)
        start=time.time()-read('restored.json')['total_seconds']
        with (out/'resumes.jsonl').open('a') as f:
            f.write(json.dumps(dict(timestamp=time.time(),completed=history[-1]['round'],prior=read('restored.json')))+'\n')
        (out/'restored.json').rename(out/f'restored-{time.time_ns()}.json')
        print(out,flush=True)
    else:
        out=Path(tempfile.mkdtemp(dir=STATE,prefix='twitter-pool-' if twitter else 'tpcc-pool-'));start=time.time()
        print(out,flush=True)
        before=snapshot()['current']|current()
        save(out/'original.json',before)
        verify(out)
        shutil.copy2(OLD,out/'before.cnf')
        save(out/'protocol.json',dict(stages=["independent_proposals","nominate","branch_refinement","balanced_rank_with_hypotheses"],warmup=30,measure=120,workers=10,workload=os.environ['QTUNE_BENCHMARK'],
             scale=int(doc.findtext('scalefactor')),weights=doc.findtext('works/work/weights'),objective='TPS',rounds=rounds,
             xml_sha256=hashlib.sha256(config.read_bytes()).hexdigest(),started=start))
    def stop(*a):raise KeyboardInterrupt
    signal.signal(signal.SIGTERM,stop)
    try:
        OLD.rename(HELD)
        execute(out,start,rounds,bool(resume))
    finally:
        signal.signal(signal.SIGTERM,signal.SIG_IGN)
        if HELD.exists():
            if OLD.exists():raise RuntimeError('External file edit detected')
            paused=NEW.with_suffix('.paused-'+out.name)
            if NEW.exists():NEW.rename(paused)
            HELD.rename(OLD)
            restart(out,'restore')
            verify(out)
            if snapshot()['current']|current()!=before:raise RuntimeError('Check original.json')
            save(out/'restored.json',dict(restored=True,total_seconds=time.time()-start))
            if paused.exists():
                shutil.copy2(paused,out/'last-candidate.cnf')
            print('Restored pre-run settings',flush=True)

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--run-tpcc-and-restart',action='store_true')
    mode.add_argument('--run-twitter-and-restart',action='store_true')
    parser.add_argument('--rounds',type=int,default=10,choices=range(1,51))
    parser.add_argument('--resume')
    args=parser.parse_args()
    with (STATE/'online.lock').open('w') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        run(args.run_twitter_and_restart,args.rounds,args.resume)
