"""DB-BERT pilot using Qtune's shared isolated replay service."""
import csv, fcntl, json, os, signal, shutil, subprocess, time
from pathlib import Path
from core import STATE, ROOT, sql, save
from queue50 import bench, deploy, measure, PATCH, HELD, G
from upstream import append

D=STATE/'dbbert50'
WORK=['tpcc','twitter','ycsb','smallbank','tpch','job']
SRC=ROOT/'sources/dbbert'
PIN='120a61c60f3679589bc89373a3edad71f70d73df'
# Only adjustable, numeric options with bounded MySQL 8 domains.
def domains():
    good={r['variable_name'] for r in csv.DictReader(open(ROOT.parent/'DTune/vendor/DiagTune/resources/mysql_knobs_global.csv'))}
    units={'innodb_buffer_pool_size':G,'join_buffer_size':128,'read_buffer_size':4096,
           'max_heap_table_size':1024,'binlog_cache_size':4096,'key_buffer_size':4096,
           'innodb_redo_log_capacity':1024*1024}
    caps=dict(innodb_buffer_pool_size=8*G,innodb_redo_log_capacity=G,innodb_log_buffer_size=256*2**20,
        innodb_io_capacity=40000,innodb_io_capacity_max=80000,innodb_read_io_threads=64,
        innodb_write_io_threads=64,innodb_purge_threads=32,innodb_page_cleaners=8,
        innodb_thread_concurrency=1024,innodb_concurrency_tickets=2**32-1,
        innodb_old_blocks_time=100000,innodb_lru_scan_depth=10240,
        innodb_max_dirty_pages_pct=99,innodb_max_dirty_pages_pct_lwm=99,
        innodb_adaptive_flushing_lwm=70,innodb_change_buffer_max_size=50,
        innodb_read_ahead_threshold=64,innodb_spin_wait_delay=6000,
        innodb_sync_spin_loops=30000,innodb_adaptive_hash_index_parts=512,
        thread_cache_size=1024,table_open_cache=4000,table_definition_cache=65536,
        table_open_cache_instances=64,max_connections=1000,back_log=4096,
        optimizer_search_depth=62,eq_range_index_dive_limit=2**32-1,host_cache_size=65536)
    for k in ('key_buffer_size tmp_table_size max_heap_table_size join_buffer_size sort_buffer_size '
              'read_buffer_size read_rnd_buffer_size binlog_cache_size myisam_sort_buffer_size '
              'bulk_insert_buffer_size innodb_sort_buffer_size').split():caps[k]=128*2**20
    floors={'max_connections':32,'innodb_io_capacity':100,'innodb_io_capacity_max':200,
            'innodb_redo_log_capacity':128*2**20,'innodb_buffer_pool_size':G}
    result={}
    for k,a,b in sql("select lower(variable_name),min_value,max_value from performance_schema.variables_info "
                     "where min_value regexp '^[0-9]+$' and max_value regexp '^[0-9]+$'"):
        if k not in good or k not in caps or k in bench.REF['fixed_values']:continue
        unit=units.get(k,1)
        lo=max(int(a),floors.get(k,0))
        hi=min(int(b),caps[k])
        if lo<hi:result[k]=[((lo+unit-1)//unit)*unit,hi//unit*unit,unit]
    return result

def replay(w,i,cfg,limits):
    folder=D/w
    t=time.monotonic()
    for k,v in cfg.items():
        lo,hi,u=limits[k]
        if type(v)!=int or not lo<=v<=hi or v%u:raise ValueError(k)
    if i==0:
        assert not cfg
        deploy({},True)
        if w in bench.SOURCES:bench.restore_dataset(w)
        bench.initialize_stats(w)
    try:
        deploy(cfg,i==0)
    except (ValueError,subprocess.CalledProcessError) as e:
        if i==0:raise
        append(folder/'rejected.jsonl',dict(config=cfg,reason=str(e)[:200]))
        deploy({},True)
        return {'error':True}
    if not i:bench.preflight.check(w,folder)
    result,m=measure(w,i)
    append(folder/'history.jsonl',dict(step=i,config=cfg,wall_s=time.monotonic()-t,**result))
    with (folder/'rounds.csv').open('a') as f:
        writer=csv.writer(f)
        if not i:writer.writerow(['step','unit','throughput','p95_ms'])
        writer.writerow([i,'QPS' if w in ('tpch','job') else 'TPS',result['throughput'],result['p95_ms']])
    return dict(error=False,throughput=result['throughput'])

def main():
    os.umask(0o077)
    bench.D=D
    git=['git','-c','safe.directory='+str(SRC),'-C',str(SRC)]
    assert subprocess.check_output(git+['rev-parse','HEAD'],text=True).strip()==PIN
    subprocess.run(git+['diff','--quiet','HEAD'],check=True)
    lock=(STATE/'online.lock').open('a')
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    assert not (D/'PAUSE').exists() and not HELD.exists() and not PATCH.exists() and bench.OLD.is_file()
    assert not any((D/w/'history.jsonl').exists() for w in WORK)
    assert not int(sql("select count(*) from information_schema.processlist where command!='Daemon' and id!=connection_id()")[0][0])
    limits=domains()
    args=dict(domains=limits,hardware=dict(memory=8*G,disk=shutil.disk_usage('/var/lib/mysql').total,
              cores=len(os.sched_getaffinity(0))),work=WORK)
    save(D/'settings.json',args)
    def stop(*a):raise SystemExit(143)
    signal.signal(signal.SIGTERM,stop)
    original=bench.OLD.read_bytes()
    held=False
    finished=[]
    with (D/'model.log').open('a') as err:
        worker=subprocess.Popen([str(D/'env/bin/python'),'-u','bertbench/worker.py'],stdin=subprocess.PIPE,
               stdout=subprocess.PIPE,stderr=err,text=True,env=dict(os.environ,PYTHONPATH='',HF_HUB_OFFLINE='1',
               TRANSFORMERS_OFFLINE='1',PYTHONHASHSEED='0',HF_HOME=str(D/'hf')))
        try:
            for line in worker.stdout:
                if (D/'PAUSE').exists():raise SystemExit(143)
                msg=json.loads(line)
                op=msg['op']
                answer={}
                if op=='init':answer=args
                elif op=='hints':
                    assert msg['count']>0
                    save(D/'hints.json',msg)
                    bench.OLD.rename(HELD)
                    held=True
                elif op=='workload':
                    assert held and msg['name']==WORK[len(finished)]
                    w=msg['name']
                    (D/w).mkdir(exist_ok=True)
                    n=0
                    fails=0
                elif op=='evaluate':
                    assert held and n<=50
                    answer=replay(w,n,msg['cfg'],limits)
                    if not answer['error']:n+=1
                    else:
                        fails+=1
                        if fails>20:raise RuntimeError('deployment error limit')
                elif op=='progress':
                    answer={'done':n==51}
                    if n==51:finished.append(w)
                else:raise ValueError(op)
                print(json.dumps(answer),file=worker.stdin,flush=True)
            assert worker.wait()==0 and finished==WORK
        finally:
            if worker.poll() is None:worker.terminate()
            if held and HELD.read_bytes()==original and not bench.OLD.exists():
                PATCH.unlink(missing_ok=True)
                HELD.rename(bench.OLD)
                bench.restart()
                save(D/'restored.json',dict(restored=True,completed=finished))
if __name__=='__main__':main()
