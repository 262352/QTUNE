import os,sys,fcntl,time,tempfile,json,signal,csv,subprocess
from pathlib import Path
from twitter_input import workload as tw,CFG
from core import STATE,ROOT,sql,workload
from feedback import measure
from bench import run
import xml.etree.ElementTree as ET
os.umask(0o077)
lock=open(STATE/'online.lock','a')
fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
out=Path(sys.argv[1]).resolve()
assert out==STATE/'sense-FEG5ha'/'confirm' and not (out/'samples.jsonl').exists()
knobs={'sort_buffer_size':'2097152','innodb_log_writer_threads':'OFF','eq_range_index_dive_limit':'1','innodb_spin_wait_delay':'30','binlog_group_commit_sync_delay':'100','innodb_adaptive_hash_index':'OFF'}
def read():
 return dict(sql("show global variables where variable_name in ("+','.join("'"+k+"'" for k in [*knobs,'sync_binlog','innodb_flush_log_at_trx_commit'])+")"))
base=read()
assert len(base)==8 and base['sync_binlog']==base['innodb_flush_log_at_trx_commit']=='1'
assert all(base[k]!=v for k,v in knobs.items())
def setv(k,v):
 assert k in knobs and v in (base[k],knobs[k])
 sql('set global '+k+'='+v)
def commit(db):
 return list(map(int,sql("select sum(count_star),sum(sum_timer_wait) from performance_schema.events_statements_summary_by_digest where schema_name='"+db+"' and digest_text like 'COMMIT%'")[0]))
def stop(*a):raise KeyboardInterrupt
signal.signal(signal.SIGTERM,stop)
def check():
 assert read()==base
 assert sql("show global status like 'Threads_connected'")[0][1]=='1'
def sample(k,i):
 check()
 try:
  if k:setv(k,knobs[k])
  assert read()==(base|({k:knobs[k]} if k else {}))
  c=commit(db)
  x=measure(str(ROOT/'bench.py'),secs,tmp/'one.txt',collector)
  n,p=[b-a for a,b in zip(c,commit(db))]
  assert n>0 and p>0
  x.update(db=db,i=i,knob=k or 'base',value=knobs.get(k),commit_ms=p/n/1e9,commits=n,elapsed=time.time()-start)
  assert read()==(base|({k:knobs[k]} if k else {}))
  with open(out/'samples.jsonl','a') as f:print(json.dumps(x),file=f)
  print(db,i,k or 'base',round(x['metrics']['tps'],2),round(x['commit_ms'],4),len(x['rows']),round(x['wall_seconds'],1),flush=True)
 finally:
  if k:setv(k,base[k])
  check()
start=time.time()
secs=45
seq=list(knobs)
order=[None,'innodb_log_writer_threads',None]
(out/'protocol.json').write_text(json.dumps(dict(base=base,tests=knobs,order=order,both_extra=["eq_range_index_dive_limit",None],seconds=secs,warm=35,started=start),indent=2))
with tempfile.TemporaryDirectory(dir=out) as wd:
 tmp=Path(wd)
 for db,collector,xml in [('tpcc',workload,Path('/opt/dtune/tpcc.local.xml')),('qttwitter',tw,CFG)]:
  check()
  tree=ET.parse(xml)
  assert tree.findtext('terminals')=='10' and tree.findtext('works/work/rate')=='unlimited' and tree.findtext('url').split('?')[0].endswith('/'+db)
  os.environ.update(QTUNE_BENCHMARK='twitter' if db=='qttwitter' else 'tpcc',QTUNE_BENCH_CONFIG=str(xml),TPCC_CONFIG=str(xml))
  print(db,'warm',flush=True)
  run(35,tmp/'warm.txt')
  for i,k in enumerate(order):sample(k,i)
  if db in ('tpcc','qttwitter'):
   sample('eq_range_index_dive_limit',3)
   sample(None,4)
check()
print('verified restored',time.time()-start,flush=True)
