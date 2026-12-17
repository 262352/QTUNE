import sys,subprocess,tempfile,csv,json,fcntl
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from cooperate import *
from knob_info import render,SW,ADDED,BOOL
from formal import verify
from collections import Counter
lock=open(STATE/'online.lock','a')
fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
s=snapshot();b=s['current']|current();p=limits(s,b)
check(b,p,s)
reg=json.loads((STATE/'mysql_knobs.json').read_text())
records=reg['variables']
docs=knowledge(p)
assert all(r['description'] for r in records.values())
assert len(docs)==len(b)==len(p)
for k in ADDED:
 assert records[k]['option_file']=='Yes',k
assert not any(k in p for k in ['sync_binlog','innodb_flush_log_at_trx_commit','innodb_doublewrite'])
v=verify(STATE)
assert all(v[0]!='unclassified' for v in docs.values())
assert set(BOOL)=={k for k in ADDED if records[k].get('type')=='Boolean'}
assert set(b)==set(p)
for key in ADDED:
 lo,hi,step=p[key]
 if hi==lo:raise ValueError('fixed '+key)
 for val in (lo,hi):check(b|{key:val},p,s)
for key in ['innodb_log_writer_threads','innodb_adaptive_hash_index','optimizer_switch.mrr']:
 try:check(b|{key:2},p,s)
 except ValueError:pass
 else:raise AssertionError(key)

test=b|{'innodb_log_writer_threads':0,'innodb_adaptive_hash_index':0,'innodb_write_io_threads':8,OP+'mrr_cost_based':0,OP+'index_condition_pushdown':0}
check(test,p,s)
with tempfile.NamedTemporaryFile(mode='w',suffix='.cnf') as f:
 f.write(render(test,test));f.flush()
 r=subprocess.run(['mysqld','--defaults-file='+f.name,'--validate-config','--user=mysql'],capture_output=True,text=True)
 if r.returncode:raise RuntimeError(r.stderr[:800])
print('mysqld validated',len(p))
for k in SW:
 x=sql("SET SESSION optimizer_switch='"+k[len(OP):]+"="+('off' if b[k] else 'on')+"'; SELECT @@session.optimizer_switch")[0][0]
 assert dict(t.split('=') for t in x.split(','))[k[len(OP):]]==('off' if b[k] else 'on')
print('session readback',len(SW))
assert snapshot()['current']|current()==b
with open(STATE/'mysql_inventory.csv','w',encoding='utf-8-sig') as f:
 writer=csv.writer(f)
 writer.writerow('name mode scope type default instance_min instance_max role executable baseline experiment_min experiment_max step description source gptuner diagtune'.split())
 for k in sorted(set(records)|set(SW)):
  r=records.get(k,records['optimizer_switch'])
  writer.writerow([k]+[r.get(t,'') if k not in SW else {'mode':'dynamic','scope':'Global, Session','type':'Boolean','default':'','instance_min':0,'instance_max':1}[t] for t in ['mode','scope','type','default','instance_min','instance_max']]+[docs[k][0] if k in SW else r['role'],int(k in p),b.get(k,''),*p.get(k,['','','']),docs[k][2] if k in SW else r['description'],r.get('source_code') or r.get('url'),r['gptuner'],r['diagtune']])
print('baseline',len(b),'catalog',len(records),'roles',Counter(v[0] for v in docs.values()))
