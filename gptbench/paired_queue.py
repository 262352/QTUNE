"""Matched 60-slot evaluation. One queue, one exclusive DB lock, two optimizers."""
import os, time, json, fcntl, signal, shutil, subprocess, statistics, math, sys, contextlib, traceback, csv
from pathlib import Path
from core import STATE, save, sql
from paired_metrics import ROOT as P, CLIENTS, SCHEMA, ycsb, analytical, reset_ycsb, connect
import official as g, queue50 as a, upstream as u, search, signals, preflight, native_limits
from upstream import read,append
N=60
CONSERVATIVE_SCORING=False
SINGLE_TRIAL=False
def log(**kw):
    x=dict(utc=time.strftime('%FT%TZ',time.gmtime()),pid=os.getpid(),**kw)
    save(P/'status.json',x)
    print(x,flush=True)
def objective(w,m):
    return m['p95_ms'] if w=='tpch' else -m['rate']
def gain(base,best):
    return (base-best)*100/abs(base)
def metrics():
    return {k:int(v) for k,v in (s.split('\t') for s in subprocess.check_output(['mysql','-NBe',
        "select name,count from information_schema.innodb_metrics where status='enabled' order by name"],
        text=True,timeout=180).splitlines())}
def check_budget(w,c):
    default_pool=int(g.REF['required_values']['innodb_buffer_pool_size'])
    ram=int(c.get('innodb_buffer_pool_size',default_pool))
    per=sum(int(c.get(k,0)) for k in ('join_buffer_size','sort_buffer_size','read_buffer_size','tmp_table_size','query_prealloc_size'))
    return ram+CLIENTS[w]*per <= min(read(P/'bounds.json')['budget'],int(.85*g.psutil.virtual_memory().available)+min(4*2**30,int(sql('select @@innodb_buffer_pool_size')[0][0]))) and not 0<int(c.get('max_user_connections',0))<CLIENTS[w]
class InvalidCandidate(ValueError):
    """The isolated trial failed, but a verified default restart succeeded."""

def startup_config(requested, initial, cap, limit):
    # MySQL starts with one pool instance below 1 GiB. The startup unit
    # above it is recorded separately from the small baseline's chunk.
    conf = dict(requested)
    key = 'innodb_buffer_pool_size'
    if key not in conf:
        return conf
    size = int(conf[key])
    chunk = int(conf.get('innodb_buffer_pool_chunk_size',initial['innodb_buffer_pool_chunk_size']))
    if size <= 0 or chunk <= 0:
        raise InvalidCandidate('invalid pool or chunk size')
    instances = int(conf.get('innodb_buffer_pool_instances',0))
    unit = chunk if size < 2**30 else (instances*chunk if instances else int(cap['chunk']))
    if unit <= 0:
        raise InvalidCandidate('invalid pool unit')
    aligned = ((size + unit - 1)//unit)*unit
    if aligned > min(int(cap['poolcap']),int(limit)):
        raise InvalidCandidate('aligned pool exceeds search or memory limit')
    conf[key] = aligned
    return conf

def activate_candidate(w, c):
    if not c:
        return activate(w,c)
    try:
        return activate(w,c)
    except (ValueError, MemoryError, g.mysql.connector.Error,
            subprocess.CalledProcessError, subprocess.TimeoutExpired, RuntimeError) as exc:
        # Never consume a trial on a disk, baseline or recovery failure.
        if isinstance(exc, RuntimeError) and not str(exc).startswith(
                ('setting mismatch ', 'mysql unavailable', 'unexpected warm cache')):
            raise
        a.deploy({},True)
        raise InvalidCandidate(str(exc)[:240]) from exc

def activate(w,c):
    if shutil.disk_usage('/var/lib/mysql').free<9*2**30:raise RuntimeError('Low free space')
    if w=='ycsb':
        # Restore under defaults; do not inherit candidate-specific writes or connection limits.
        if a.PATCH.exists():a.deploy({},True)
        reset_ycsb()
    # Both restart without a restored buffer pool. Respect runtime-only and startup settings.
    if c and set(c)==set(g.names()):
        v=a.deploy({},True)
        db=g.Database(w)
        db.planned=c
        db._connect()
        try:
            for k,x in c.items():db.set_knob(k,x)
            db.reconfigure()
            v.update(db.actual)
        finally:db._disconnect()
    else:
        v=a.deploy(c,not c)
    if v['innodb_buffer_pool_load_at_startup']!='OFF':raise RuntimeError('unexpected warm cache')
    if not c:
        keys=set(g.names())|set(u.catalog(v,g.REF['fixed_values'])[0].values())|set(g.REF['required_values'])
        snapshot={k:v[k] for k in sorted(keys)}
        path=P/'shared_defaults.json'
        if path.exists():assert read(path)==snapshot
        else:save(path,snapshot)
    return v
def trial(w,method,n,c,repeat):
    log(workload=w,method=method,round=n,repeat=repeat,state='restart')
    v=activate(w,c)
    log(workload=w,method=method,round=n,repeat=repeat,state='benchmark')
    m=ycsb() if w=='ycsb' else analytical(w)
    m.update(cost=objective(w,m),metric=metrics(),actual={k:v[k] for k in c})
    assert m['rate']>0 and m['p95_ms']>0
    return m
def evaluate(w,method,n,c,threshold,force=False):
    path=P/method/w
    t=time.monotonic()
    samples=[]
    conservative = CONSERVATIVE_SCORING
    for i in range(1,5 if conservative and not force else 4):
        for retry in range(3):
            try:
                m=trial(w,method,n,c,i)
                break
            except InvalidCandidate:
                raise
            except Exception:
                traceback.print_exc()
                if retry==2:raise
                time.sleep(15)
        samples.append(m)
        if i==1 and not force and (SINGLE_TRIAL or m['cost']>threshold or (conservative and m['cost']==threshold)):break
    if not conservative:
        pick=sorted(samples,key=lambda x:x['cost'])[len(samples)//2]
    elif n in (0,'control'):
        pick=max(samples,key=lambda x:x['rate'])
    elif force or len(samples)==1:
        pick=min(samples,key=lambda x:x['rate'])
    else:
        assert len(samples)==4
        pick=min(samples,key=lambda x:x['rate'])
    return dict(round=n,config=c,selected_repeat=samples.index(pick)+1,
        policy='max3' if conservative and n in (0,'control') else 'min4' if conservative and len(samples)==4 else 'single' if len(samples)==1 else 'min3' if conservative else 'median',
        cost=pick['cost'],rate=pick['rate'],p95_ms=pick['p95_ms'],
        metric=pick['metric'],samples=[{k:v for k,v in x.items() if k!='metric' or conservative} for x in samples],
        wall_s=round(time.monotonic()-t,2),valid=True)
def commit(path,rows,r):
    assert len(rows)==r['round']
    append(path/'history.jsonl',r)
    rows.append(r)
    write(path,rows)
def write(path,rows):
    dest=path/'rounds.csv'
    best=rows[0]['cost']
    with dest.with_suffix('.tmp').open('w') as f:
        wr=csv.writer(f)
        wr.writerow(['round','valid','TPS_or_QPS','p95_ms','best_primary','best_gain_pct','repeats','wall_s','round_gain_pct','raw_rates','baseline_max','policy','selected_repeat'])
        for x in rows:
            if x['valid'] and x.get('policy')!='single_unconfirmed':best=min(best,x['cost'])
            wr.writerow([x['round'],x['valid'],x.get('rate'),x.get('p95_ms'),abs(best),round(gain(rows[0]['cost'],best),4),len(x.get('samples',[])),x.get('wall_s'),round(gain(rows[0]['cost'],x['cost']),4) if x['valid'] else '',json.dumps([s['rate'] for s in x.get('samples',[])]),abs(rows[0]['cost']),x.get('policy'),x.get('selected_repeat')])
    dest.with_suffix('.tmp').replace(dest)
    log(workload=path.name,method=path.parent.name,round=rows[-1]['round'],state='recorded',gain=gain(rows[0]['cost'],best))
def picked(rows):
    return min((r for r in rows if r['valid'] and r.get('policy')!='single_unconfirmed'),key=lambda r:r['cost'])
class Matched:
    def get_default_result(self):
        return abs(self.history[0]['cost'])
    def set_and_replay(self,config,seed=0):
        try:
            vals=dict(config)
            vals={k:vals['special_'+k] if str(vals.get('control_'+k))=='1' else vals[k] for k in self.target_knobs}
            c=g.project({k:str(x) for k,x in vals.items()},self.dbms.bounds,self.dbms.knob_info)
            if 0<c.get('max_user_connections',0)<CLIENTS[self.w]:c['max_user_connections']=CLIENTS[self.w]
            n=len(self.history)
            if n>N:raise RuntimeError('budget exhausted')
            if check_budget(self.w,c):
                try:r=evaluate(self.w,'gpt',n,c,picked(self.history)['cost'])
                except (ValueError,g.mysql.connector.Error) as e:
                    r=dict(round=n,config=c,cost=1e9,valid=False,error=str(e)[:160])
            else:
                r=dict(round=n,config=c,cost=1e9,valid=False,error='budget')
            commit(self.out,self.history,r)
            return r['cost']
        except Exception:
            traceback.print_exc()
            raise SystemExit('measurement failed, stop rather than feed failure as performance')
class Coarse(Matched,g.Coarse):pass
class Fine(Matched,g.Fine):pass
def gpt(w,path,rows):
    (path/'optimization_results/mysql/log').mkdir(parents=True,exist_ok=True)
    link=path/'knowledge_collection'
    if not link.exists():link.symlink_to(P/'knowledge_collection',target_is_directory=True)
    with contextlib.chdir(path):
        if len(rows)<31:
            coarse=Coarse(w,'coarse',rows)
            coarse.optimize(name='coarse',trials_number=30,initial_config_number=10)
            assert len(rows)==31
        if len(rows)<N+1:
            fine=Fine(w,'fine',rows)
            fine.coarse_path=str(path/'smac3_output/coarse/1/runhistory.json')
            fine.optimize(name='fine',trials_number=N)
        assert len(rows)==N+1
def agent(w,path,rows):
    u.D=search.D=path.parent
    old=search.catalog
    def catalog(v,fixed):
        ids,brief,full=u.catalog(v,fixed)
        for i,k in ids.items():
            if k=='max_user_connections':
                for d in (brief,full):d[i]['min']=max(d[i]['min'],CLIENTS[w])
            if k=='innodb_buffer_pool_size':
                for d in (brief,full):d[i]['max']=min(d[i]['max'],read(P/'bounds.json')['poolcap'])
        return ids,brief,full
    search.catalog=catalog
    context=read(path/'features.json')
    v=read(path/'initial.json')
    names,bounds=search.init(w,context,v,g.REF['fixed_values'])
    past=[]
    for r in rows:
        past.append(dict(round=r['round'],throughput=0 if not r['valid'] else (1000/r['cost'] if w=='tpch' else r['rate']),
            knob=r['knob'] if r['round'] else u.actual(v,names),metric=r['metric']))
    ledger=path/'beams.jsonl'
    pending={x['layer']:x['chosen'] for x in map(json.loads,ledger.read_text().splitlines())} if ledger.exists() else {}
    while len(rows)<=N:
        n=len(rows)
        layer=(n-1)//u.K+1
        if layer not in pending:
            log(method='agent',workload=w,round=n,state='beam')
            pending[layer]=search.expand(w,layer,context,names,bounds,v,past)
        knob=pending[layer][(n-1)%u.K]
        requested={names[i]:x for i,x in knob.items()}
        c=requested
        try:
            if SINGLE_TRIAL and 'innodb_buffer_pool_size' in requested:
                cap=read(P/'bounds.json')
                pool_id=next(i for i in knob if names[i]=='innodb_buffer_pool_size')
                c=startup_config(requested,v,cap,bounds[pool_id]['max_value'])
            if not check_budget(w,c):
                raise InvalidCandidate('budget')
            r=evaluate(w,'agent',n,c,picked(rows)['cost'])
            applied=r['samples'][r['selected_repeat']-1]['actual']
            r['knob']=u.actual(applied,names)
        except InvalidCandidate as exc:
            r=dict(round=n,config=c,cost=1e9,knob=knob,valid=False,metric={},
                   error=str(exc),policy='invalid',samples=[])
            log(workload=w,method='agent',round=n,state='invalid_candidate',error=str(exc))
        r['requested_config']=requested
        commit(path,rows,r)
        past.append(dict(round=n,knob=r['knob'],metric=r['metric'],
                         throughput=0 if not r['valid'] else (1000/r['cost'] if w=='tpch' else r['rate'])))
    search.catalog=old
def execute(w,method):
    path=P/method/w
    path.mkdir(parents=True,exist_ok=True)
    if (path/'validated.json').exists():return
    g.D=path.parent
    g.K=P/'knowledge_collection/mysql'
    if method=='gpt' and not (g.D/'bounds.json').exists():shutil.copyfile(P/'bounds.json',g.D/'bounds.json')
    hist=path/'history.jsonl'
    rows=[json.loads(l) for l in hist.read_text().splitlines()] if hist.exists() else []
    if not rows:
        base=evaluate(w,method,0,{},None,True)
        if method=='agent':
            context=signals.profile(w)
            context['hardware']=context['hardware'].replace('10 concurrent clients',str(CLIENTS[w])+' concurrent clients')
            context['hardware']+=' Objective: '+('maximize 1000 / P95 latency in ms (reported as a throughput-equivalent score, higher is better).' if w=='tpch' else 'maximize aggregate measured requests per second.' if w=='chbenchmark' else 'maximize successful completions per second.')
            save(path/'features.json',context)
            v=dict(sql('show global variables'))
            keys=set(u.catalog(v,g.REF['fixed_values'])[0].values())|{g.POOL,g.LOW,g.HIGH,'innodb_buffer_pool_instances','innodb_buffer_pool_chunk_size','innodb_io_capacity','open_files_limit','innodb_page_size'}
            save(path/'initial.json',{k:v[k] for k in keys})
        commit(path,rows,base)
    else:write(path,rows)
    (agent if method=='agent' else gpt)(w,path,rows)
    best=picked(rows)
    if SINGLE_TRIAL:
        save(path/'validated.json',dict(best_round=best['round'],baseline=abs(rows[0]['cost']),
            search_best=abs(best['cost']),validation_performed=False,search_gain_pct=gain(rows[0]['cost'],best['cost'])))
        return
    for name,config in [('winner',best['config']),('control',{})]:
        f=path/(name+'.json')
        if not f.exists():save(f,evaluate(w,method,name,config,None,True))
    x=read(path/'winner.json')['cost']
    y=read(path/'control.json')['cost']
    save(path/'validated.json',dict(best_round=best['round'],baseline=abs(rows[0]['cost']),
        search_best=abs(best['cost']),winner=abs(x),default_after=abs(y),
        validated_gain_pct=gain(rows[0]['cost'],x),vs_final_control_pct=gain(y,x),
        metric='P95 ms' if w=='tpch' else 'TPS' if w in ('twitter','ycsb') else 'aggregate requests/s' if w=='chbenchmark' else 'QPS'))
def main():
    os.umask(0o077)
    guard=(P/'paired.lock').open('a')
    fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
    archive=STATE/'binlog-backup-40'
    if (archive/'manifest').exists():
        log(state='waiting for verified archive to avoid concurrent disk load')
        while not (archive/'manifest').read_text().splitlines()[-1].startswith('archived '):
            if (archive/'error').stat().st_size:raise RuntimeError('inspect archive errors')
            time.sleep(10)
    lock=(STATE/'online.lock').open('a')
    log(state='waiting for exclusive database access')
    fcntl.flock(lock,fcntl.LOCK_EX)
    u.verify_source()
    assert all((P/(w+'.ready')).exists() for w in ['tpch','ycsb'])
    assert (STATE/'gpt100/job.ready').exists()
    assert g.OLD.is_file() and not g.HELD.exists() and not a.PATCH.exists() and not a.HELD.exists()
    override=g.OLD.with_name('zz-zz-paired60.cnf')
    assert not override.exists()
    assert not int(sql("select count(*) from information_schema.processlist where command!='Daemon' and id!=connection_id()")[0][0])
    preflight.SCHEMA.update(SCHEMA)
    preflight.SCALE['tpch'].update(customer=15000,orders=150000,supplier=1000,part=20000,partsupp=80000)
    preflight.SCALE['ycsb']['usertable']=100000
    g.D=P
    save(P/'protocol.json',dict(budget=N,clients=CLIENTS,model=u.MODEL,seed=0,optimizer_seed=1,
        isolation='SERIALIZABLE',ycsb='SF100 mix 50/5/15/10/10/10 successful requests/sec',
        tpch='SF0.1 pooled p95 ms; record QPS',job='113 fixed statements, full-batch QPS',
        warmup_seconds=15,window_seconds={'tpch':60,'ycsb':60},defaults=3,record_confirmations=2,
        final_winner=3,final_control=3,agent_pin=u.PIN,gpt_knobs=g.names()))
    if (P/'knowledge_collection').exists() and not (P/'bounds.json').exists():
        raise RuntimeError('incomplete metadata')
    signal.signal(signal.SIGTERM,lambda *_:sys.exit(143))
    log(state='prepare')
    try:
        g.OLD.rename(a.HELD)
        override.write_text('[mysqld]\ninnodb_buffer_pool_load_at_startup=OFF\ninnodb_buffer_pool_dump_at_shutdown=OFF\n')
        override.chmod(0o644)
        a.deploy({},True)
        if not (P/'bounds.json').exists():
            native_limits.prepare(P,g.KG,g.names(),clients=16)
        for w in ('ycsb','tpch','job'):
            if (P/(w+'.stats.json')).exists():continue
            if w=='ycsb':reset_ycsb()
            with connect(w) as db, db.cursor() as cur:
                save(P/(w+'.stats.json'),preflight.inspect(cur,w,SCHEMA[w],True))
        for w in ('ycsb','tpch','job'):
            for method in (['agent','gpt'] if w=='tpch' else ['gpt','agent']):
                execute(w,method)
    finally:
        signal.signal(signal.SIGTERM,signal.SIG_IGN)
        if a.HELD.is_file() and not g.OLD.exists():
            a.PATCH.unlink(missing_ok=True)
            override.unlink(missing_ok=True)
            a.HELD.rename(g.OLD)
            g.restart()
    log(state='finished')
if __name__=='__main__':
    try:main()
    except BaseException as e:
        if (P/'status.json').exists() and read(P/'status.json')['pid']==os.getpid():
            log(state='stopped',last=read(P/'status.json'),error=type(e).__name__)
        raise
