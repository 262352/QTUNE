"""DTune-aligned 50 trial TPC-C runner for the dedicated openguass MySQL instance."""
import argparse, fcntl, json, os, signal, subprocess, tempfile, time, shutil, hashlib
import xml.etree.ElementTree as ET
from pathlib import Path
import trial
from core import STATE, ROOT, save, sql
from resources import snapshot
from feedback import measure, feedback
from online import apply, restore, difference
from council import check
from agents import snap

STATIC=('innodb_write_io_threads','innodb_read_io_threads','innodb_purge_threads','innodb_page_cleaners','innodb_doublewrite_pages')
OLD=Path('/etc/mysql/mysql.conf.d/zz-diagtune-tuning.cnf')
HELD=OLD.with_suffix('.qtune-held')
NEW=OLD.with_name('zz-qtune-formal.cnf')
DT=ROOT.parent/'DTune/runs/20261211_044308_deepseek'
XML=Path('/opt/dtune/tpcc.local.xml')
BENCH=ROOT/'bench.py'
GOAL="""PRIMARY OBJECTIVE FOR EVERY EXPERT: MAXIMIZE measured full-workload TPC-C TPS (BenchBase requests/second). P95 is diagnostic only. Do not optimize a ratio or accept slower throughput for latency. Local experts prioritize queries with plausible impact on total TPS. Only return one listed option. Restart-only parameters are deployed before the whole workload. A change to innodb_write_io_threads or innodb_read_io_threads controls background I/O concurrency; page cleaners flush dirty pages; purge threads reclaim old versions; doublewrite pages controls batch size, not durability. More threads can add contention. Seek throughput evidence, avoid interpreting a single run as proof. Stage 1 is a startup-knob trial. Other rounds allow both kinds.
"""
def current():
    v=dict(sql('show global variables'))
    return {k:int(v[k]) for k in STATIC}

def verify(out):
    v=dict(sql('show global variables'))
    req=json.loads((DT/'baseline_preflight.json').read_text())['required_values']
    if any(v[k].lower()!=str(x).lower() for k,x in req.items()):raise RuntimeError('DTune baseline/durability mismatch')
    if snapshot()['status']['Threads_connected']!=1:raise RuntimeError('MySQL not isolated')
    return {k:v[k] for k in req}

def restart(out,label):
    with (out/'service.log').open('a') as log:
        for command,budget in [(['mysqld','--validate-config'],90),(['service','mysql','stop'],600),(['service','mysql','start'],90)]:
            t=time.time()
            subprocess.run(command,check=True,stdout=log,stderr=subprocess.STDOUT,timeout=budget)
            event=dict(stage=label,command=command[-1],seconds=round(time.time()-t,3))
            with (out/'lifecycle.jsonl').open('a') as f:f.write(json.dumps(event)+'\n')

        for _ in range(45):
            if subprocess.run(['mysqladmin','--protocol=socket','-uroot','ping'],stdout=log,stderr=log,timeout=5).returncode==0:return
            time.sleep(2)
        raise RuntimeError('MySQL not ready')

def static_options(base):
    info=snapshot()
    limit=max(4,min(12,int(info['system']['cpus'])))
    instances=int(sql('select @@innodb_buffer_pool_instances')[0][0])
    opts={k:sorted(set([base[k]]+[n for n in (2,3,4,5,6,8,10,12) if n<=limit and (k!='innodb_page_cleaners' or n<=instances)])) for k in STATIC}
    opts['innodb_doublewrite_pages']=sorted(set([base['innodb_doublewrite_pages'],8,16,24,32,48,64,96,128]))
    return opts

def extend(choices,s,h):
    incumbent=h[s['best_round']]
    if len(h)==1:choices.clear()
    for k,vs in s['static_options'].items():
        a=incumbent['static'][k]
        for direction in (1,-1):
            for v in sorted(vs,key=lambda v:abs(v-a)):
                if (v-a)*direction<=0:continue
                if any(t['static']==incumbent['static']|{k:v} and t['config']==incumbent['config'] for t in h):continue
                choices['restart'+str(len(choices))]=dict(changes={k:v},support=['startup'])
                break

def install(out,target,opts,i):
    if set(target)!=set(STATIC) or any(target[k] not in opts[k] for k in STATIC):raise ValueError('Static guard')
    tmp=NEW.with_suffix('.tmp-qtune')
    with tmp.open('x') as f:
        f.write('[mysqld]\n'+''.join(f'{k} = {v}\n' for k,v in target.items()))
    tmp.chmod(0o644);tmp.replace(NEW)
    restart(out,i)
    if current()!=target:raise ValueError('Startup setting mismatch')

def execute(out,start):
    restart(out,'baseline')
    base=snapshot(); original=base['current']; initial=current()
    opts=static_options(initial)
    save(out/'baseline_config.json',dict(vars=verify(out),config=original,static=initial,options=opts,system=base['system']))
    src=json.loads((STATE/'clustering/adaptive.json').read_text())['sets']['tpcc']
    save(out/'input.json',src)
    history=[];prev={};best=None;best_round=0;target=original;st=initial
    for i in range(51):
        tick=time.time()
        save(out/'pending.json',dict(round=i,config=target,static=st))
        if current()!=st:
            verify(out);install(out,st,opts,i)
        verify(out)
        owned={}
        try:
            apply(original,target,owned)
            print('round',i,'verified',st,difference(original,target),'warmup 30s',flush=True)
            subprocess.run(
                [os.sys.executable,str(BENCH),'30',str(out/f'warm-{i}.txt')],check=True,timeout=210)
            if current()!=st:raise RuntimeError('Unexpected startup knob drift')
            print('round',i,'measurement 120s',flush=True)
            obs=measure(str(BENCH),120,out/f'{i}.txt')
            obs['static']=current()
            if obs['static']!=st or target!=obs['config']:raise RuntimeError('Deployment mismatch')
            save(out/f'{i}-measurement.json',obs)
        finally:restore(original,owned)
        ref=best or obs
        if i==0:
            ids,groups=trial.mapping(src,obs['rows'])
            save(out/'groups.json',dict(ids=ids,groups=groups))
            prefix=GOAL+trial.profile(src,ids).replace('subject to the p95 guard','as the sole objective')
            (out/'shared-prompt.txt').write_text(prefix)
        stats=feedback(obs['rows'],ref['rows'] if i else [])
        for k in ids:
            if k not in stats:stats[k]=feedback([],[dict(id=k,calls=0,ps=0)])[k]
        accepted=not i or obs['metrics']['tps']>ref['metrics']['tps']
        if accepted:best=obs;best_round=i
        h=dict(round=i,config=target,static=st,metrics=obs['metrics'],trial=difference(ref['config']|ref['static'],target|st),
               accepted=accepted,reference=ref['metrics'],benchmark_seconds=obs['wall_seconds'],best=best['metrics'],measured_elapsed=time.time()-start)
        history.append(h);save(out/'history.json',history);save(out/f'{i}-feedback.json',stats)
        print('measured',i,obs['metrics'],'best',best_round,flush=True)
        if i<50:
            s=snapshot();s.update(current=best['config'],best_round=best_round,static_options=opts)
            result=trial.council(src,groups,ids,prefix,stats,s,history,obs,prev,extend)
            delta=result['selected']
            prev={k:dict(suggested=v['proposal'],applied=bool(v['proposal']) and v['proposal'].items()<=delta.items()) for k,v in result['reports'].items()}
            st=best['static']|{k:v for k,v in delta.items() if k in STATIC}
            dyn={k:v for k,v in delta.items() if k not in STATIC}
            check(s,dyn);target=best['config']|dyn
            h['next']=delta;save(out/f'{i}-decision.json',result)
        h.update(seconds=round(time.time()-tick,2),api=trial.usage(tick))
        save(out/'history.json',history)
        save(out/'summary.json',dict(completed=i,best_round=best_round,objective='maximize TPS',total_seconds=time.time()-start,
            best=best['metrics'],best_config=best['config']|best['static'],baseline=history[0]['metrics'],api=trial.usage(start)))

def run():
    os.environ.update(QTUNE_FAST='1',QTUNE_USAGE='1',TPCC_CONFIG=str(XML))
    doc=ET.parse(XML)
    for k,v in [('terminals','10'),('scalefactor','20'),('isolation','TRANSACTION_REPEATABLE_READ'),('works/work/weights','45,43,4,4,4'),('works/work/rate','unlimited')]:
        if doc.findtext(k)!=v:raise ValueError(k)
    if NEW.exists() or HELD.exists() or not OLD.is_file() or OLD.is_symlink():raise RuntimeError('Check MySQL fragment state')
    if int(sql('select count(*) from performance_schema.persisted_variables')[0][0]):raise RuntimeError('Persisted globals')
    out=Path(tempfile.mkdtemp(dir=STATE,prefix='formal50-'));start=time.time()
    print(out,flush=True)
    before=snapshot()['current']|current()
    save(out/'original.json',before)
    verify(out)
    shutil.copy2(OLD,out/'before.cnf')
    save(out/'protocol.json',dict(warmup=30,measure=120,workers=10,warehouses=20,objective='TPS',rounds=50,
         xml_sha256=hashlib.sha256(XML.read_bytes()).hexdigest(),started=start))
    def stop(*a):raise KeyboardInterrupt
    signal.signal(signal.SIGTERM,stop)
    try:
        OLD.rename(HELD)
        execute(out,start)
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
    parser.add_argument('--run-tpcc-and-restart',action='store_true',required=True)
    parser.parse_args()
    with (STATE/'online.lock').open('w') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        run()
