"""Dedicated MySQL only. Keep the DiagTune fragment untouched and restore on exit."""
import csv, json, os, time, tempfile, subprocess, fcntl, signal, shutil, re, traceback, sys, math
from pathlib import Path
from datasets import E, bb
from bo import Rejected
import analytics
from knowledge import D, STATE, ROOT, WORK, REF, read, save, cache, sql, select, ranges, num
BASE=Path('/etc/mysql/mysql.conf.d/zz-diagtune-tuning.cnf')
HOLD=BASE.with_suffix('.gpt100-held')
TEST=BASE.with_name('zz-gpt100.cnf')
REQ=read(REF)
def idle():
    if int(sql("select count(*) from information_schema.processlist where command!='Daemon' and id!=connection_id()")[0][0]):raise RuntimeError('other MySQL clients')
def restart():
    with (D/'service.log').open('a') as f:
        for c,secs in [(['mysqld','--validate-config'],90),(['service','mysql','stop'],600),(['service','mysql','start'],150)]:
            subprocess.run(c,stdout=f,stderr=f,check=True,timeout=secs)
    for _ in range(45):
        if not subprocess.call(['mysqladmin','ping'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL):return
        time.sleep(2)
    raise RuntimeError('mysql restart')
def apply(config):
    idle()
    if shutil.disk_usage('/var/lib/mysql').free<12*1024**3:raise OSError('disk reserve')
    if config:
        p=TEST.with_suffix('.gpt100-new')
        with p.open('w') as f:
            f.write('[mysqld]\n')
            for k,v in config.items():
                assert re.fullmatch('[a-z0-9_]+',k) and type(v)==int
                if k!='sql_buffer_result':f.write(f'{k} = {v}\n')
        p.chmod(0o644)
        p.replace(TEST)
    else:TEST.unlink(missing_ok=True)
    restart()
    if 'sql_buffer_result' in config:
        sql('SET GLOBAL sql_buffer_result='+str(config['sql_buffer_result']))
    raw=dict(sql('show global variables'))
    for k,v in REQ['required_values'].items():
        if k not in config and raw[k].lower()!=v.lower():raise RuntimeError('baseline '+k)
    for k,v in config.items():
        if num(raw[k])!=v:raise Rejected((k,raw[k],v))
    idle()
def timed(w,seconds):
    if w in WORK[-2:]:return analytics.run(w,seconds)
    src={'tpcc':Path('/opt/dtune/tpcc.local.xml'),'twitter':STATE/'twitter.private.xml'}.get(w,D/(w+'.xml'))
    doc=E.parse(src)
    assert doc.findtext('terminals')=='10' and doc.findtext('isolation')=='TRANSACTION_REPEATABLE_READ'
    assert doc.findtext('works/work/rate')=='unlimited' and len(doc.findall('works/work'))==1
    doc.find('works/work/time').text=str(seconds)
    if w=='ycsb':doc.find('works/work/weights').text='95,0,0,5,0,0'
    with tempfile.TemporaryDirectory() as td:
        tmp=Path(td)
        cfg=tmp/'bench.xml'
        doc.write(cfg)
        log=D/w/'bench.log'
        bb(w,cfg,tmp,False,log)
        s=re.sub(r'\x1b\[[0-9;]*m','',log.read_text(errors='replace'))
        if not re.search(r'Unexpected SQL Errors:\s*<EMPTY>\s*Unknown Status Transactions:',s):raise RuntimeError('BenchBase SQL errors')
        f,=tmp.glob('*.summary.json')
        a=read(f)
        assert a['DBMS Type'].upper()=='MYSQL'
        p=a['Latency Distribution']
        r=float(a['Throughput (requests/second)'])
        if not math.isfinite(r) or r<=0:raise ValueError('bad throughput')
        return dict(throughput=r,p95_ms=p['95th Percentile Latency (microseconds)']/1000,p99_ms=p['99th Percentile Latency (microseconds)']/1000,completed=round(r*seconds),weights=doc.findtext('works/work/weights'),scale=doc.findtext('scalefactor'))
def status(w,i,state):
    save(D/'status.json',dict(workload=w,round=i,state=state,utc=time.strftime('%FT%TZ',time.gmtime()),pid=os.getpid()))
    print(w,i,state,time.strftime('%T'),flush=True)
def report(w,hist):
    d=D/w
    fields='round phase unit throughput gain_pct best best_gain_pct p95_ms p99_ms completed coverage wall_s restart_s warm_s bench_s'.split()
    with (d/'rounds.tmp').open('w') as f:
        writer=csv.DictWriter(f,fields,extrasaction='ignore')
        writer.writeheader()
        for r in hist:writer.writerow(r)
    (d/'rounds.tmp').replace(d/'rounds.csv')
    best=max(hist,key=lambda x:x['throughput'])
    return dict(workload=w,round=len(hist)-1,unit=best['unit'],base=hist[0]['throughput'],best=best['throughput'],best_round=best['round'],gain_pct=best['gain_pct'],p95_ms=best['p95_ms'],wall_s=round(sum(x['wall_s'] for x in hist),3))
def summary():
    result=[]
    for w in WORK:
        p=D/w/'history.json'
        if p.exists():result.append(report(w,read(p)))
    save(D/'summary.json',result)
def execute(w):
    d=D/w
    d.mkdir(exist_ok=True)
    if w=='job':analytics.import_job()
    if w in WORK[2:] and not (D/(w+'.ready')).exists():raise RuntimeError('missing dataset '+w)
    if w in WORK[-2:]:analytics.explain(w)
    path=d/'history.json'
    rows=read(path) if path.exists() else []
    if len(rows)>=101:return
    def bench(config,phase,t):
        i=len(rows)
        status(w,i,'restart')
        t1=time.time()
        apply(config)
        t2=time.time()
        status(w,i,'warmup')
        timed(w,30)
        t3=time.time()
        status(w,i,'measure')
        m=timed(w,120)
        t4=time.time()
        y=m['throughput']
        if i==0 and y<=0:raise ValueError('zero baseline')
        ref=rows[0]['throughput'] if rows else y
        best=max(y,rows[-1]['best'] if rows else y)
        return dict(m,round=i,phase=phase,unit={'ycsb':'ops/s','tpch':'QPS','job':'QPS'}.get(w,'TPS'),config=config,gain_pct=round((y/ref-1)*100,4),best=best,best_gain_pct=round((best/ref-1)*100,4),wall_s=round(t4-t,3),restart_s=round(t2-t1,3),warm_s=round(t3-t2,3),bench_s=round(t4-t3,3),end_utc=time.strftime('%FT%TZ',time.gmtime()))
    if not rows:
        base=bench({},'baseline',time.time())
        rows.append(base)
        save(path,rows);summary()
    if 'raw' not in rows[0]:
        status(w,0,'DeepSeek')
        plans=analytics.explain(w,rows[0]['slow']) if w in WORK[-2:] else []
        params=cache(d/'selected.json',lambda:select(w,plans))
        kg=cache(d/'ranges.json',lambda:ranges(params))
        rows[0].update(config={k:u*b for k,(_,_,u,b) in params.items()},raw={})
        from bo import space,decode
        raw={k:str(v) for k,v in dict(space(params,kg,False).get_default_configuration()).items()}
        assert decode(raw,params)==rows[0]['config']
        rows[0]['raw']=raw
        save(path,rows)
    params=read(d/'selected.json')
    kg=read(d/'ranges.json')
    def measure(config,raw,phase,t):
        for i in range(3):
            try:
                record=bench(config,phase,t)
                break
            except Rejected:
                raise
            except Exception:
                traceback.print_exc()
                if i==2:raise
                TEST.unlink(missing_ok=True);restart()
        record['raw']=raw
        save(path,rows+[record]);summary()
        print(w,len(rows),record['throughput'],record['best_gain_pct'],flush=True)
        return record
    from bo import trials
    trials(d,params,kg,rows,measure)
    status(w,100,'complete')
def main():
    os.umask(0o077)
    (D/'pid').write_text(str(os.getpid()))
    lock=(STATE/'online.lock').open('a')
    status('datasets',None,'waiting for loader lock')
    fcntl.flock(lock,fcntl.LOCK_EX)
    for w in ('smallbank','ycsb','tpch'):
        if not (D/(w+'.ready')).exists():raise RuntimeError('load not complete '+w)
    save(D/'manifest.json',dict(bench_seconds=120,warmup_seconds=30,clients=10,workloads=WORK,
         seed=1,rounds=100,coarse=30,fine=70,model=os.environ['QTUNE_MODEL'],
         mysql=sql('select version()')[0][0],gptuner=subprocess.check_output(['git','-C',str(ROOT/'sources/GPTuner'),'rev-parse','HEAD'],text=True).strip(),
         revision=subprocess.check_output(['git','-C',str(ROOT),'rev-parse','HEAD'],text=True).strip(),
         objective='throughput',fixed=REQ['fixed_values'],baseline=REQ['hardware_baseline']))
    idle()
    assert BASE.is_file() and not BASE.is_symlink() and not HOLD.exists() and not TEST.exists()
    before=BASE.read_bytes()
    (D/'pid').write_text(str(os.getpid()))
    signal.signal(signal.SIGTERM,lambda *_:sys.exit(143))
    errors=[]
    try:
        BASE.rename(HOLD)
        for w in WORK:
            for attempt in range(3):
                try:
                    if w!=WORK[0] or attempt:apply({})
                    execute(w)
                    break
                except Exception:
                    traceback.print_exc()
                    TEST.unlink(missing_ok=True);restart()
                    if attempt==2:
                        errors.append(w)
                        save(D/'failed.json',errors)
                    else:time.sleep(30)
    finally:
        signal.signal(signal.SIGTERM,signal.SIG_IGN)
        if HOLD.exists() and not BASE.exists() and HOLD.read_bytes()==before:
            TEST.unlink(missing_ok=True)
            HOLD.rename(BASE)
            restart()
            save(D/'restored.json',dict(restored=BASE.read_bytes()==before))
    status('all',None,'failed '+str(errors) if errors else 'complete')
if __name__=='__main__':main()
