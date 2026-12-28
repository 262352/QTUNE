"""One locked queue, one warm-up/measurement per step. Run from the Qtune checkout."""
import csv, fcntl, json, math, os, re, shutil, signal, subprocess, time, traceback
from pathlib import Path
from core import STATE, sql, save
import official as bench
from upstream import rank, D, MODEL, PIN, K, H, R, N, actual, append, read, verify_source
from signals import metrics, profile
from search import init, expand, unique

WORK=['twitter','tpcc','ycsb','smallbank','tpch','job']
STEPS=50
HELD=bench.OLD.with_suffix('.agent50-held')
PATCH=bench.OLD.with_name('zz-zz-agent50.cnf')
bench.D=D
G=2**30

def status(w,n,stage):
    bench.status(w,'AgentTune',n,0,stage)

def deploy(values,baseline=False):
    if shutil.disk_usage('/var/lib/mysql').free<8*G:raise OSError('low disk space')
    if values:
        pool=values.get('innodb_buffer_pool_size',4*G)
        per=sum(values.get(k,0) for k in ('join_buffer_size','sort_buffer_size','read_buffer_size',
                        'query_prealloc_size','tmp_table_size'))
        if pool+10*per>.85*bench.psutil.virtual_memory().available+min(4*G,int(sql('select @@innodb_buffer_pool_size')[0][0])):
            raise MemoryError('memory budget')
        lines=['[mysqld]']
        for key,x in sorted(values.items()):
            if not re.fullmatch('[a-z0-9_]+',key) or not re.fullmatch('[A-Za-z0-9_]+',str(x)):
                raise ValueError('bad MySQL option')
            lines.append(f'{key} = {x}')
        tmp=PATCH.with_suffix('.writing')
        tmp.write_text('\n'.join(lines)+'\n')
        tmp.chmod(0o644)
        tmp.replace(PATCH)
    else:
        PATCH.unlink(missing_ok=True)
    bench.restart()
    v=dict(sql('show global variables'))
    bench.verify(v,baseline)
    for k,x in values.items():
        if v[k].lower()==str(x).lower():continue
        if re.fullmatch('[0-9.]+',v[k]) and str(x).isdigit() and float(v[k])==int(x):continue
        raise ValueError(f'configuration readback {k}: requested {x}, actual {v[k]}')
    return v

def measure(w,n):
    status(w,n,'warmup')
    from handshake import warmup
    warmup(lambda:bench.timed(w,30),D/w/'bench.log',
           lambda i:status(w,n,'catalog handshake retry '+str(i)))
    status(w,n,'measure')
    result=bench.timed(w,120)
    if result['throughput']<=0 or not math.isfinite(result['throughput']):
        raise ValueError('no measured completions')
    return result,metrics()

def write(w,rows):
    p=D/w/'rounds.csv'
    best=-1
    with p.with_suffix('.tmp').open('w') as f:
        writer=csv.writer(f)
        writer.writerow('round,layer,unit,throughput,best,best_gain_pct,p95_ms,mean_ms,wall_s,end_utc'.split(','))
        for item in rows:
            n=item['round']
            best=max(best,item['throughput'])
            gain=(best/rows[0]['throughput']-1)*100
            writer.writerow([n,(n+K-1)//K,'QPS' if w in ('tpch','job') else 'TPS',
                             round(item['throughput'],6),round(best,6),round(gain,4),item['p95_ms'],
                             item['mean_ms'],item['wall_s'],item['end_utc']])
    p.with_suffix('.tmp').replace(p)

def record(w,n,rows,values,knobs,measured,started):
    result,metric=measured
    row=dict(round=n,config=values,knob=knobs,metric=metric,**result,
             wall_s=round(time.monotonic()-started,3),end_utc=time.strftime('%FT%TZ',time.gmtime()))
    append(D/w/'history.jsonl',row)
    rows.append(row)
    write(w,rows)
    print('REPLAY',w,n,row['throughput'],flush=True)

def run(w):
    folder=D/w
    folder.mkdir(exist_ok=True)
    history=folder/'history.jsonl'
    rows=[json.loads(line) for line in history.read_text().splitlines()] if history.exists() else []
    if rows:
        assert [r['round'] for r in rows]==list(range(len(rows)))
        write(w,rows)
    if len(rows)==STEPS+1:return
    if w=='job' and not (bench.INPUT/'job.ready').exists():
        status(w,0,'resume JOB import')
        import sys
        subprocess.run([sys.executable,'-c','import analytics;analytics.import_job()'],check=True)
    status(w,len(rows),'baseline restart')
    v=deploy({},True)
    fixed=bench.REF['fixed_values']
    if not rows:
        if w in bench.SOURCES:
            status(w,0,'restore pristine dataset once')
            bench.restore_dataset(w)
        bench.initialize_stats(w)
        start=time.monotonic()
        v=deploy({},True)
        bench.preflight.check(w,folder)
        measured=measure(w,0)
        context=profile(w)
        save(folder/'features.json',context)
        status(w,0,'select and prune')
        names,bounds=init(w,context,v,fixed)
        defaults=actual(v,names)
        record(w,0,rows,{k:defaults[i] for i,k in names.items()},defaults,measured,start)
    else:
        bench.preflight.check(w,folder)
        context=read(folder/'features.json')
        names,bounds=init(w,context,v,fixed)
    ledger=folder/'beams.jsonl'
    pending={item['layer']:item['chosen'] for item in map(json.loads,ledger.read_text().splitlines())} if ledger.exists() else {}

    for layer in range((len(rows)-1)//K+1,STEPS//K+1):
        begin=time.monotonic()
        status(w,len(rows),'beam search')
        candidates=pending.get(layer)
        if not candidates:candidates=expand(w,layer,context,names,bounds,v,rows)
        layer_data=json.loads(ledger.read_text().splitlines()[-1])
        pool=unique([x['checked'] for x in layer_data['samples'] if 'checked' in x])
        assert len(unique(candidates))==K
        used=[]
        for offset,knobs in enumerate(candidates):
            n=(layer-1)*K+1+offset
            if n<len(rows):
                used.append(rows[n]['knob'])
                continue
            assert n==len(rows)
            while True:
                if knobs in used:raise RuntimeError('repeated beam configuration')
                values={names[i]:x for i,x in knobs.items()}
                if any(k in fixed for k in values):raise RuntimeError('durability change')
                status(w,n,'apply and restart')
                try:
                    deploy(values)
                    break
                except (ValueError,subprocess.CalledProcessError) as exc:
                    append(folder/'invalid.jsonl',dict(step=n,config=values,error=str(exc)[:300]))
                    deploy({},True)
                    pool=[x for x in pool if x!=knobs and x not in used and x not in candidates[offset+1:]]
                    if not pool:raise
                    knobs=rank(pool,bounds)[0]
            used.append(knobs)
            measured=measure(w,n)
            record(w,n,rows,values,knobs,measured,begin)
            begin=time.monotonic()
    status(w,STEPS,'complete')

def main():
    os.umask(0o077)
    verify_source()
    D.mkdir(exist_ok=True)
    lock=(STATE/'online.lock').open('a')
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    assert bench.OLD.is_file() and not bench.OLD.is_symlink() and not HELD.exists() and not PATCH.exists()
    assert not bench.HELD.exists()
    assert not int(sql("select count(*) from information_schema.processlist where command!='Daemon' and id!=connection_id()")[0][0])
    for w in bench.SOURCES:
        assert (bench.SOURCE/(w+'.sql')).is_file() and (bench.SOURCE/('g38'+w+'.owned')).is_file()
    (D/'pid').write_text(str(os.getpid()))
    save(D/'manifest.json',dict(upstream=PIN,workloads=WORK,model=MODEL,step_budget=STEPS,baseline_separate=True,
        branch=R,beam=K,memory=H,selected=N,terminals=10,warmup_s=30,measure_s=120,repeat=1,
        version=sql('select version()')[0][0],fixed=bench.REF['fixed_values']))
    def stop(*args):raise SystemExit(143)
    signal.signal(signal.SIGTERM,stop)
    before=bench.OLD.read_bytes()
    failures=[]
    try:
        bench.OLD.rename(HELD)
        for w in WORK:
            try:run(w)
            except Exception as exc:
                traceback.print_exc()
                failures.append(dict(workload=w,error=type(exc).__name__))
                save(D/'failed.json',failures)
                if isinstance(exc,(OSError,MemoryError)) or getattr(exc,'status_code',None) in (401,402,403):
                    raise
                deploy({},True)
    finally:
        signal.signal(signal.SIGTERM,signal.SIG_IGN)
        if HELD.exists() and HELD.read_bytes()==before and not bench.OLD.exists():
            PATCH.unlink(missing_ok=True)
            HELD.rename(bench.OLD)
            bench.restart()
            save(D/'restored.json',dict(restored=bench.OLD.read_bytes()==before))
    save(D/'failed.json',failures)
    status('all',None,'finished with '+str(len(failures))+' failed workloads')
    if failures:raise SystemExit(1)

if __name__=='__main__':main()
