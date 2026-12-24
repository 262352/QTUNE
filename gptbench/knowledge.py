"""DeepSeek frontend for GPTuner's system/workload/query scores and structured ranges."""
from core import ROOT, STATE, ask, save, sql
import json, csv, os, time, math
from pathlib import Path
D=STATE/'gpt100'
SRC=ROOT/'sources/GPTuner'
DT=ROOT.parent/'DTune'
REF=DT/'runs/20261211_044308_deepseek/baseline_preflight.json'
KG=SRC/'knowledge_collection/mysql'
WORK=['tpcc','twitter','ycsb','smallbank','tpch','job']
os.environ.update(QTUNE_ENV=str(DT/'.env'),QTUNE_MODEL='deepseek-flash',QTUNE_FAST='1',QTUNE_USAGE='1',QTUNE_TRACE=str(D))
def read(p):return json.loads(p.read_text())
def cache(p,fn):
    if not p.exists():save(p,fn())
    return read(p)
def score(w,plans=()):
    d=D/w
    d.mkdir(exist_ok=True)
    keys=sorted(set(dict(sql('show global variables')))&{r['variable_name'] for r in csv.DictReader((DT/'vendor/DiagTune/resources/mysql_knobs_global.csv').open())})
    def scores(label,extra):
        def build():
            ans={}
            for i in range(0,len(keys),30):
                names=keys[i:i+30]
                for _ in range(3):
                    a=ask('GPTuner MySQL DBA. Score EVERY candidate knob from 0 to 1 by importance to throughput at the requested level. Return a flat JSON object mapping each name to a numeric score, no explanation.',dict(phase=label,candidates=names,context=extra))
                    if all(type(a.get(k)) in [float,int] and 0<=a[k]<=1 for k in names):break
                else:raise ValueError('incomplete knob scores')
                ans.update({k:a[k] for k in names})
            return ans
        return cache((D if label=='system' else d)/(label+'.json'),build)
    parts=[scores('system','General MySQL 8.0 InnoDB performance'),scores('workload',[w,'OLAP' if w in WORK[-2:] else 'OLTP',10])]
    for i,p in enumerate(plans):parts.append(scores('plan'+str(i),p))
    return sorted(keys,key=lambda k:-sum(a[k] for a in parts))
def domain():
    # One unit is a legal MySQL step. Use a whole GiB per pool resize (8 x 128 MiB).
    M=1024**2
    G=1024*M
    avail=int(next(x.split()[1] for x in open('/proc/meminfo') if x.startswith('MemAvailable:')))*1024
    c=Path('/sys/fs/cgroup')
    if (c/'memory.max').read_text().strip()!='max':avail=min(avail,int((c/'memory.max').read_text())-int((c/'memory.current').read_text()))
    cap=min(16,4+avail//(4*G))
    assert cap>=4
    r={}
    def add(s,a,b,u=1):
        for k in s.split():r[k]=[a,b,u]
    add('innodb_adaptive_hash_index innodb_adaptive_flushing innodb_flush_sync innodb_random_read_ahead innodb_log_writer_threads innodb_log_compressed_pages innodb_use_fdatasync innodb_stats_persistent innodb_stats_auto_recalc optimizer_prune_level sql_buffer_result binlog_transaction_compression',0,1)
    add('innodb_buffer_pool_size',2,cap,G)
    add('innodb_redo_log_capacity',128,4096,M)
    add('innodb_log_buffer_size',1,256,M)
    add('tmp_table_size max_heap_table_size',1,128,M)
    add('temptable_max_ram temptable_max_mmap',32,2048,M)
    add('sort_buffer_size join_buffer_size read_buffer_size read_rnd_buffer_size binlog_cache_size binlog_stmt_cache_size',32,8192,1024)
    add('range_optimizer_max_mem_size',1,128,M)
    add('innodb_thread_concurrency innodb_commit_concurrency',0,96)
    add('innodb_concurrency_tickets',1,20000)
    add('innodb_read_io_threads innodb_write_io_threads innodb_purge_threads',1,32)
    add('innodb_page_cleaners',1,8)
    add('innodb_doublewrite_pages',1,128)
    add('innodb_adaptive_hash_index_parts',1,64)
    add('innodb_io_capacity',100,4000)
    add('innodb_io_capacity_max',200,16000)
    add('innodb_lru_scan_depth',100,8192)
    add('innodb_flush_neighbors',0,2)
    add('innodb_max_dirty_pages_pct',20,99)
    add('innodb_max_dirty_pages_pct_lwm',0,60)
    add('innodb_adaptive_flushing_lwm',0,70)
    add('innodb_flushing_avg_loops',1,1000)
    add('innodb_old_blocks_pct',5,95)
    add('innodb_old_blocks_time',0,5000)
    add('innodb_read_ahead_threshold',0,64)
    add('innodb_purge_batch_size',1,5000)
    add('innodb_purge_rseg_truncate_frequency',1,128)
    add('innodb_spin_wait_delay',0,100)
    add('innodb_sync_spin_loops',0,500)
    add('innodb_thread_sleep_delay innodb_adaptive_max_sleep_delay',0,1000000)
    add('innodb_log_spin_cpu_abs_lwm innodb_log_wait_for_flush_spin_hwm',0,1000)
    add('innodb_log_spin_cpu_pct_hwm',0,100)
    add('innodb_change_buffer_max_size',0,50)
    add('innodb_stats_persistent_sample_pages innodb_stats_transient_sample_pages',1,256)
    add('table_open_cache',512,16000)
    add('table_definition_cache',400,8000)
    add('table_open_cache_instances',1,64)
    add('thread_cache_size',0,256)
    add('optimizer_search_depth',0,62)
    add('eq_range_index_dive_limit',0,2000)
    add('max_connections',64,512)
    add('back_log',64,1024)
    add('innodb_open_files',512,16000)
    add('innodb_sync_array_size',1,64)
    return r
def num(v):return {'ON':1,'OFF':0}.get(v) if v in ('ON','OFF') else int(float(v))
def select(w,plans):
    rank=score(w,plans)
    d=D/w
    raw=dict(sql('show global variables'))
    keys={}
    for k in rank:
        if k not in bounds:continue
        l,h,u=bounds[k]
        if l*u<=num(raw[k])<=h*u and num(raw[k])%u==0:keys[k]=[l,h,u,num(raw[k])//u]
    top=list(keys)[:50]
    assert len(top)==50
    a=cache(d/'dependencies.json',lambda:ask('GPTuner dependency analysis. Return JSON {"knob_list":[]} with names from remaining only that must be jointly tuned with selected MySQL knobs.',dict(phase='dependencies',selected=top,remaining=list(keys)[50:])))
    return {k:keys[k] for k in keys if k in top or k in (a.get('knob_list') or [])}
def ranges(params):
    result={}
    for k,v in params.items():
        if v[:2]==[0,1]:result[k]=[0,1,[]]
    todo=sorted(set(params)-set(result))
    for i in range(0,len(todo),10):
        batch={}
        for k in todo[i:i+10]:
            f=KG/'structured_knowledge/normal'/(k+'.json')
            t=KG/'tuning_lake'/(k+'.txt')
            batch[k]=[params[k],read(f) if f.exists() else None,t.read_text()[:550] if t.exists() else None]
        a=ask('GPTuner structured knowledge update. Each item contains [limits, prior knowledge for a different machine, tuning lake excerpt]. Limits are [min,max,unit multiplier,default]. Return JSON mapping EVERY name to [lower,upper,[suggested values]] as integers IN STEP UNITS, not bytes. Adapt prior knowledge using MySQL manual knowledge and hardware. Include default in range. No more than 4 suggestions. Never exceed limits.',dict(phase='knowledge',cpu=os.cpu_count(),clients=10,knobs=batch))
        for k,((l,h,u,b),_,_) in batch.items():
            x,y,z=a[k]
            lo=max(l,min(int(x),b));hi=min(h,max(int(y),b))
            if lo==hi:lo,hi=l,h
            result[k]=[lo,hi,sorted({int(t) for t in z if lo<=int(t)<=hi})]
    return result
bounds=cache(D/'limits.json',domain)
if __name__=='__main__':
    for w in WORK:
        print('scoring',w,flush=True)
        score(w)
