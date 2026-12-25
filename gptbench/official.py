"""Dedicated MySQL evaluation adapter for the upstream GPTuner stages."""
import csv, os, sys, json, time, signal, subprocess, math, statistics, re, fcntl, shutil, tempfile, traceback
from pathlib import Path
from official_kg import D as SOURCE, SRC, K as KG, TARGET, names, DT, ROOT, STATE, save
from native_limits import prepare,project,POOL,LOW,HIGH
CONTINUOUS=os.environ.get('GPTUNER_TPCC_MODE','snapshot')
if CONTINUOUS not in ('snapshot','continuous'):raise ValueError('unknown TPC-C dataset mode')
D=STATE/('gpt38stream' if CONTINUOUS=='continuous' else 'gpt38fixed')
K=D/'knowledge_collection/mysql'
from core import sql
from datasets import E, bb
import analytics
import preflight
from dbms.mysql import MysqlDBMS
from config_recommender.coarse_stage import CoarseStage
from config_recommender.fine_stage import FineStage
import space_optimizer.default_space as upstream
import mysql.connector, psutil
INPUT=STATE/'gpt100'
WORK=['tpcc','twitter','ycsb','smallbank','tpch','job']
SOURCES={'tpcc':'tpcc','twitter':'qttwitter','smallbank':'gptsmallbank'}
OLD=Path('/etc/mysql/mysql.conf.d/zz-diagtune-tuning.cnf')
HELD=OLD.with_suffix('.official38-held')
REF=json.loads((DT/'runs/20261211_044308_deepseek/baseline_preflight.json').read_text())
def status(w,stage,i,repeat,state):
    data=dict(workload=w,stage=stage,round=i,repeat=repeat,state=state,pid=os.getpid(),utc=time.strftime('%FT%TZ',time.gmtime()))
    save(D/'status.json',data)
    print('STATUS',data,flush=True)
def restart():
    with (D/'service.log').open('a') as f:
        for c in [['mysqld','--validate-config'],['service','mysql','stop'],['service','mysql','start']]:
            subprocess.run(c,stdout=f,stderr=f,check=True,timeout=1500)
    for _ in range(50):
        if not subprocess.call(['mysqladmin','ping'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL):return
        time.sleep(2)
    raise RuntimeError('mysql unavailable')
def verify(v,base=False):
    for k,x in REF['required_values' if base else 'fixed_values'].items():
        if v[k].lower()!=x.lower():raise RuntimeError('setting mismatch '+k)
def dataset(w):
    dst='g38'+w
    assert w in SOURCES
    marker=SOURCE/(dst+'.owned')
    if not marker.exists():
        sql('CREATE DATABASE '+dst)
        marker.touch()
        sql(f"GRANT SELECT,INSERT,UPDATE,DELETE ON {dst}.* TO 'dtune'@'localhost'")
    dump=SOURCE/(w+'.sql')
    if not dump.exists():
        tmp=dump.with_suffix('.sql.tmp')
        with tmp.open('xb') as f:
            subprocess.run(['mysqldump','--single-transaction','--no-tablespaces','--skip-triggers','--set-gtid-purged=OFF','--skip-add-locks','--skip-lock-tables',SOURCES[w]],stdout=f,check=True)
        tmp.replace(dump)
    return dst,dump
def restore_dataset(w):
    dst,dump=dataset(w)
    if w=='tpcc' and (D/'fresh-template').exists():
        (D/'fresh-template').unlink()
        return
    if sql('select * from performance_schema.replication_connection_configuration limit 1') or sql("show status like 'Replica_running'")==[['Replica_running','ON']]:
        raise RuntimeError('not an isolated instance')
    # Suppress duplicate binary logs only for the template import, never for benchmark sessions.
    with dump.open('rb') as f:
        with subprocess.Popen(['mysql','--init-command=SET SESSION sql_log_bin=0',dst],stdin=f) as child:
            begin=time.monotonic()
            while child.poll() is None:
                if time.monotonic()-begin>10800:
                    child.terminate()
                    raise TimeoutError('import')
                save(D/'import.json',dict(workload=w,pid=child.pid,bytes=f.tell(),total=dump.stat().st_size,utc=time.time()))
                try:child.wait(20)
                except subprocess.TimeoutExpired:pass
            if child.returncode:raise RuntimeError('template import failed')
            save(D/'import.json',dict(workload=w,bytes=f.tell(),total=dump.stat().st_size,utc=time.time(),complete=True))
    for db in (SOURCES[w],dst):
        tables={x[0] for x in sql('show tables from '+db)}
        if db==dst:assert tables==source and len(tables)>0
        else:source=tables
def initialize_stats(w):
    status(w,'setup',0,0,'refresh and validate dataset statistics')
    report=preflight.check(w,D/w,refresh=True)
    print('DATASET',w,report['probes'],flush=True)
    if w in ('tpch','job'):
        plans=analytics.explain(w)
        if len(plans)!=(22 if w=='tpch' else 113) or not all(plans):
            raise preflight.DatasetError('incomplete analytical query plans')
        save(D/w/'plans.json',dict(total=len(plans),plans=plans))

def timed(w,seconds):
    if w in WORK[-2:]:return analytics.run(w,seconds)
    src={'tpcc':Path('/opt/dtune/tpcc.local.xml'),'twitter':STATE/'twitter.private.xml'}.get(w,INPUT/(w+'.xml'))
    doc=E.parse(src)
    assert doc.findtext('terminals')=='10' and doc.findtext('isolation')=='TRANSACTION_REPEATABLE_READ'
    assert doc.findtext('works/work/rate')=='unlimited' and len(doc.findall('works/work'))==1
    expected={'tpcc':('20','45,43,4,4,4'),'twitter':('10','1,1,7,90,1'),
              'smallbank':('1','15,15,15,25,15,15'),'ycsb':('1000','95,0,0,5,0,0')}
    if w in SOURCES:
        doc.find('url').text=doc.findtext('url').replace('/'+SOURCES[w],'/'+'g38'+w,1)
        assert doc.findtext('url').split('?')[0].endswith('/g38'+w)
    doc.find('works/work/time').text=str(seconds)
    if w=='ycsb':doc.find('works/work/weights').text='95,0,0,5,0,0'
    if (doc.findtext('scalefactor'),doc.findtext('works/work/weights'))!=expected[w]:
        raise RuntimeError('unexpected scale or mix for '+w)
    if not doc.findtext('url').split('?')[0].endswith('/'+preflight.SCHEMA[w]):
        raise RuntimeError('unexpected schema for '+w)
    with tempfile.TemporaryDirectory() as td:
        tmp=Path(td)
        cfg=tmp/'bench.xml'
        doc.write(cfg)
        log=D/w/'bench.log'
        bb(w,cfg,tmp,False,log)
        s=re.sub(r'\x1b\[[0-9;]*m','',log.read_text(errors='replace'))
        if not re.search(r'Unexpected SQL Errors:\s*<EMPTY>\s*Unknown Status Transactions:',s):raise RuntimeError('BenchBase SQL errors')
        f,=tmp.glob('*.summary.json')
        a=json.loads(f.read_text())
        assert a['DBMS Type'].upper()=='MYSQL'
        p=a['Latency Distribution']
        r=float(a['Throughput (requests/second)'])
        if not math.isfinite(r) or r<=0:raise ValueError('bad throughput')
        return dict(throughput=r,p95_ms=p['95th Percentile Latency (microseconds)']/1000,p99_ms=p['99th Percentile Latency (microseconds)']/1000,mean_ms=p['Average Latency (microseconds)']/1000,weights=doc.findtext('works/work/weights'))
class Database(MysqlDBMS):
    def __init__(self,w):
        self.name='mysql'
        self.w=w
        self.knob_info=json.loads((K/'knob_info/system_view.json').read_text())
        self.global_vars=names()
        self.config={}
        self.connection=None
        self.failed_times=0
        self.actual={}
        self.position=(w,'init',0,1)
        self.planned={}
        self.bounds=json.loads((D/'bounds.json').read_text())
    def _connect(self,db=None):
        self._disconnect()
        self.connection=mysql.connector.connect(user='root',unix_socket='/var/run/mysqld/mysqld.sock',autocommit=True)
        return True
    def update_dbms(self,statement):
        with self.connection.cursor() as c:c.execute(statement)
        return True
    def create_template(self,test):
        assert test==self.w
        dataset(test)
    def copy_db(self,target_db,source_db):
        assert target_db=='benchbase' and source_db==self.w+'_template'
        status(*self.position,'restore template')
        restore_dataset(self.w)
        initialize_stats(self.w)
    def reset_config(self):
        self._disconnect()
        status(*self.position,'restart')
        if shutil.disk_usage('/var/lib/mysql').free<12*1024**3:raise OSError('low disk')
        restart()
        v=dict(sql('show global variables'))
        verify(v,True)
        if CONTINUOUS=='continuous' or self.w not in SOURCES:
            # Verify persisted stats at the default settings, never constrain
            # the actual plan after the optimizer's candidate is deployed.
            check=preflight.check(self.w,D/self.w)
            if self.position[2]==0:
                save(D/self.w/('restart-'+self.position[1]+'.json'),check)
        self.config={}
        self.actual={k:v[k] for k in names()}
        self._connect()
    def reconfigure(self):
        self.update_dbms('flush optimizer_costs')
        self._connect()
        if self.config:
            deadline=time.monotonic()+600
            while True:
                code=sql("show global status like 'Innodb_buffer_pool_resize_status_code'")[0][1]
                v=dict(sql('show global variables'))
                if code=='0' and int(v[POOL])==self.planned[POOL]:break
                if code=='7' or time.monotonic()>deadline:raise ValueError('pool resize failed')
                time.sleep(1)
            verify(v)
            self.actual={k:v[k] for k in names()}
            mismatch={k:(x,self.actual[k]) for k,x in self.planned.items() if not math.isclose(float(self.actual[k]),x,rel_tol=0,abs_tol=1.e-6)}
            if mismatch:raise ValueError('readback '+str(mismatch))
        return True
    def set_knob(self,k,x):
        assert k in self.global_vars and re.fullmatch(r'[0-9.eE+-]+',str(x))
        # Apply the upper threshold before the low-water mark.
        if k==LOW:
            self.update_dbms('SET GLOBAL innodb_max_dirty_pages_pct_lwm=0')
            super().set_knob(HIGH,self.planned[HIGH])
        return super().set_knob(k,self.planned[k])
class Runner:
    def __init__(self,dbms,test,target_path):
        self.db=dbms
        self.w=test
        self.error=None
    def clear_summary_dir(self):pass
    def run_benchmark(self):
        try:
            status(*self.db.position,'warmup')
            timed(self.w,30)
            status(*self.db.position,'measure')
            self.db.result=timed(self.w,120)
            if self.db.result['throughput']<=0:raise ValueError('no completed requests')
        except Exception as e:
            self.error=e
            self.db.result=None
            traceback.print_exc()
    def get_throughput(self):
        if self.error:raise self.error
        return self.db.result['throughput']
    def get_latency(self):return self.db.result['mean_ms']*1000
    def check_sequence_in_file(self):return self.error is not None
upstream.BenchbaseRunner=Runner

def metric(w,r):
    return -float(r['throughput'])
def confirmation(first,best,again):
    group=[first]
    if first[0]<=best:
        group.extend([again(2),again(3)])
    return sorted(group,key=lambda p:p[0])[len(group)//2],group
class Confirm:
    def _transfer_unit(self,x):
        return super()._transfer_unit(str(x).replace('bytes','B'))
    def __init__(self,w,stage,history):
        self.history=history
        self.stage=stage
        self.w=w
        self.out=D/w
        self.best=min([a['cost'] for a in history if a['valid']] or [float('inf')])
        super().__init__(Database(w),w,1200,str(TARGET),1)
        assert self.target_knobs==names()
    def write(self,i,raw,chosen,group,started,error=''):
        cost,res,actual=chosen
        valid=res is not None
        if valid:self.best=min(self.best,cost)
        a=dict(round=i,phase=self.stage,valid=valid,cost=float(cost),throughput=res['throughput'] if valid else None,
               p95_ms=res['p95_ms'] if valid else None,mean_ms=res['mean_ms'] if valid else None,
               repeats=len(group),best=-self.best,wall_s=round(time.time()-started,3),
               end_utc=time.strftime('%FT%TZ',time.gmtime()),error=error)
        if self.history:
            ref=self.history[0]['cost']
            a['best_gain_pct']=round((ref-self.best)/abs(ref)*100,4)
        else:a['best_gain_pct']=0.
        path=self.out/'rounds.csv'
        with path.open('a') as f:
            wr=csv.DictWriter(f,list(a))
            if not f.tell():wr.writeheader()
            wr.writerow(a)
        a.update(requested=raw,planned=self.dbms.planned,actual=actual,samples=[v[1] for v in group])
        self.history.append(a)
        save(self.out/'history.json',self.history)
        status(self.w,self.stage,i,len(group),'recorded' if valid else 'penalty')
    def get_default_result(self):
        # DefaultSpace initializes its selectors just before calling this hook.
        # They apply to both the baseline and all subsequent evaluations.
        self.benchmark_latency=[]
        if CONTINUOUS=='continuous' and self.w in SOURCES:
            self.benchmark_copy_db=[w for w in self.benchmark_copy_db if w!=self.w]
        t=time.time()
        self.dbms.position=(self.w,self.stage,0,1)
        self.dbms.result=None
        baseline=super().get_default_result()
        if self.dbms.result is None:raise RuntimeError('baseline failed')
        chosen=(metric(self.w,self.dbms.result),self.dbms.result,self.dbms.actual)
        if self.stage=='coarse':self.write(0,{},chosen,[chosen],t)
        else:save(self.out/'fine_baseline.json',self.dbms.result)
        return baseline
    def set_and_replay(self,config,seed=0):
        t=time.time()
        i=len(self.history)
        raw={k:str(v) for k,v in dict(config).items()}
        db=self.dbms
        values=project({k:raw['special_'+k] if raw.get('control_'+k)=='1' else raw[k] for k in self.target_knobs},db.bounds,db.knob_info)
        db.planned=values
        def single(n):
            db.position=(self.w,self.stage,i,n)
            db.result=None
            # Do not deploy configurations that can exhaust a shared host.
            available=psutil.virtual_memory().available
            pool=int(sql('select @@innodb_buffer_pool_size')[0][0])
            needed=values['innodb_buffer_pool_size']+10*(values['join_buffer_size']+values['sort_buffer_size'])
            if needed>available*.85+min(pool,4*1024**3):
                raise MemoryError('memory budget')
            if 0<values['max_user_connections']<10:raise ValueError('connections below terminal count')
            cost=super(Confirm,self).set_and_replay_ori(config,seed)
            if db.result is None:raise ValueError('evaluation failed')
            if not math.isclose(float(cost),metric(self.w,db.result)):
                raise RuntimeError('unexpected optimizer objective')
            return float(cost),db.result,db.actual
        group=[]
        def observe(n):
            v=single(n)
            group.append(v)
            return v
        try:
            first=observe(1)
            chosen,_=confirmation(first,self.best,observe)
            self.write(i,raw,chosen,group,t)
            return chosen[0]
        except (MemoryError,ValueError,mysql.connector.Error) as e:
            cost=-float(self.penalty)/2
            self.write(i,raw,(cost,None,db.actual),group,t,str(e)[:180])
            return cost
class Coarse(Confirm,CoarseStage):pass
class Fine(Confirm,FineStage):pass
def run(w,preloaded=False):
    folder=D/w
    folder.mkdir(exist_ok=True)
    (folder/'optimization_results/mysql/log').mkdir(parents=True,exist_ok=True)
    assert not (folder/'rounds.csv').exists()
    if CONTINUOUS=='continuous' and w in SOURCES:
        status(w,'setup',0,0,'verified handoff' if preloaded else 'initial template')
        if not preloaded:restore_dataset(w)
        else:assert w=='twitter'
        if w!='tpcc':
            db='g38'+w
            tables={x[0] for x in sql('show tables from '+db)}
            if not tables or tables!={x[0] for x in sql('show tables from '+SOURCES[w])}:
                raise RuntimeError('incomplete '+w+' table set')
            save(folder/'initial.json',dict(dataset=db,tables=sorted(tables),handoff=preloaded))
    if w=='tpcc' and CONTINUOUS=='continuous':
        tables={x[0] for x in sql('show tables from g38tpcc')}
        if tables!={x[0] for x in sql('show tables from tpcc')} or len(tables)!=9:
            raise RuntimeError('incomplete TPC-C table set')
        counts=sql('select (select count(*) from g38tpcc.warehouse),(select count(*) from g38tpcc.district),(select count(*) from g38tpcc.item)')
        if list(map(int,counts[0]))!=[20,200,100000]:raise RuntimeError('unexpected TPC-C scale')
        save(folder/'initial.json',dict(dataset='g38tpcc',warehouses=20,districts=200,items=100000,binlog=sql('show master status')[0][:2]))
    if w=='job':
        status(w,'setup',0,0,'load IMDb')
        analytics.import_job()
    if CONTINUOUS=='continuous' or w not in SOURCES:initialize_stats(w)
    with __import__('contextlib').chdir(folder):
        link=folder/'knowledge_collection'
        if preloaded and link.is_symlink():
            assert link.resolve(strict=True)==(D/'knowledge_collection').resolve(strict=True)
        else:link.symlink_to(D/'knowledge_collection',target_is_directory=True)
        history=[]
        coarse=Coarse(w,'coarse',history)
        coarse.optimize(name='coarse',trials_number=30,initial_config_number=10)
        coarse.dbms._disconnect()
        assert len(history)==31
        fine=Fine(w,'fine',history)
        fine.coarse_path=str(folder/'smac3_output/coarse/1/runhistory.json')
        fine.optimize(name='fine',trials_number=100)
        fine.dbms._disconnect()
        assert len(history)==101
        status(w,'fine',100,0,'completed')
def main(after_tpcc=False,from_twitter=False):
    os.umask(0o077)
    D.mkdir(exist_ok=True)
    assert (SOURCE/'knowledge.ready').exists() and TARGET.read_text().split()==names()
    if after_tpcc and from_twitter:raise ValueError('ambiguous resume')
    pending=WORK[1:] if (after_tpcc or from_twitter) else WORK
    assert not any((D/w/'rounds.csv').exists() for w in pending)
    lock=(STATE/'online.lock').open('a')
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    assert OLD.is_file() and not OLD.is_symlink() and not HELD.exists()
    assert not int(sql("select count(*) from information_schema.processlist where command!='Daemon' and id!=connection_id()")[0][0])
    if from_twitter:
        from continue_queue import finished_tpcc
        if CONTINUOUS!='continuous' or not finished_tpcc(D):
            raise RuntimeError('resume requires completed TPC-C and continuous data')
        if not json.loads((D/'restored.json').read_text())['restored']:
            raise RuntimeError('previous run did not exit cleanly')
        if not (SOURCE/'twitter.sql').is_file() or not (SOURCE/'g38twitter.owned').exists():
            raise RuntimeError('missing Twitter snapshot or ownership marker')
        (D/'restored.json').rename(D/f'restored-{time.time_ns()}.json')
    if after_tpcc:
        assert CONTINUOUS=='continuous'
        from continue_queue import verify_ready
        verify_ready(D)
        (D/'manifest.before-switch.json').write_bytes((D/'manifest.json').read_bytes())
        (D/'restored.json').rename(D/'restored.before-switch.json')
    before=OLD.read_bytes()
    if not (D/'bounds.json').exists():prepare(D,KG,names())
    (D/'pid').write_text(str(os.getpid()))
    save(D/'manifest.json',dict(tpcc_dataset_mode=CONTINUOUS,seed=1,model='deepseek-flash',knobs=names(),coarse=30,fine=70,initial_design=10,
         warmup=30,measurement=120,terminals=10,workloads=WORK,confirmations=2,objective='throughput',continuous_workloads=list(SOURCES) if CONTINUOUS=='continuous' else [],
         resumed_after='tpcc' if (after_tpcc or from_twitter) else None,active_queue=pending,
         dataset_check='analyze initial data, verify default plans after each restart',
         units={w:('queries/s' if w in ('tpch','job') else 'transactions/s') for w in WORK},
         gptuner=subprocess.check_output(['git','-C',str(SRC),'rev-parse','HEAD'],text=True).strip()))
    signal.signal(signal.SIGTERM,lambda *_:sys.exit(143))
    failed=[]
    try:
        OLD.rename(HELD)
        for w in pending:
            try:run(w,preloaded=after_tpcc and w=='twitter')
            except Exception:
                traceback.print_exc()
                failed.append(w)
                save(D/'failed.json',failed)
                if w=='tpcc' and not (D/w/'rounds.csv').exists():raise
                restart()
    finally:
        signal.signal(signal.SIGTERM,signal.SIG_IGN)
        if HELD.exists() and not OLD.exists() and HELD.read_bytes()==before:
            HELD.rename(OLD)
            restart()
            save(D/'restored.json',dict(restored=OLD.read_bytes()==before))
    status('all','done',None,0,'finished '+str(failed))
if __name__=='__main__':
    import argparse
    parser=argparse.ArgumentParser()
    parser.add_argument('--from-twitter',action='store_true')
    main(from_twitter=parser.parse_args().from_twitter)
