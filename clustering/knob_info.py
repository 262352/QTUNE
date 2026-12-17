"""MySQL 8.0 metadata; execution requires explicit codecs and constraints."""
from pathlib import Path
import json,csv,re,sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from core import STATE,SRC,sql,KNOBS
from collections import Counter
ADDED={
 "innodb_log_writer_threads": [0,1,1],
 "innodb_adaptive_hash_index": [0,1,1],
 "innodb_adaptive_hash_index_parts": [1,64,1],
 "innodb_random_read_ahead": [0,1,1],
 "innodb_flush_sync": [0,1,1],
 "innodb_adaptive_flushing": [0,1,1],
 "innodb_log_spin_cpu_abs_lwm": [0,200,1],
 "innodb_log_spin_cpu_pct_hwm": [0,100,1],
 "innodb_log_wait_for_flush_spin_hwm": [0,5000,1],
 "innodb_thread_concurrency": [0,64,1],
 "innodb_concurrency_tickets": [100,20000,1],
 "innodb_thread_sleep_delay": [0,20000,1],
 "innodb_adaptive_max_sleep_delay": [0,200000,1],
 "innodb_commit_concurrency": [0,32,1],
 "innodb_purge_rseg_truncate_frequency": [1,128,1],
 "range_optimizer_max_mem_size": [1048576,8388608,1024],
 "thread_cache_size": [0,128,1],
 "innodb_sync_array_size": [1,32,1]
}
BOOL={k for k,b in ADDED.items() if b==[0,1,1]}
OP='optimizer_switch.'
FLAGS=dict(index_condition_pushdown='Index condition pushdown',index_merge='Merge index ranges',mrr='Multi-range read',mrr_cost_based='Cost-based MRR',block_nested_loop='Hash join eligibility on MySQL 8.0.46',batched_key_access='Batched key access needs MRR on and mrr_cost_based off',materialization='Materialize subquery',semijoin='Semijoin transformations',use_index_extensions='Include implicit PK in secondary index',condition_fanout_filter='Estimate residual filtering',derived_merge='Merge derived tables',prefer_ordering_index='ORDER BY LIMIT ordering index',skip_scan='Skip scan',derived_condition_pushdown='Push predicate into derived table')
SW={OP+k:[0,1,1] for k in FLAGS}
def decode(v,keys):
 flags=dict(x.split('=',1) for x in v['optimizer_switch'].split(','))
 bits={'ON':1,'OFF':0}
 return {k:bits[flags[k[len(OP):]].upper()] if k.startswith(OP) else bits[v[k]] if k in BOOL else int(v[k]) for k in keys}
def render(changes,full):
 values=changes.copy()
 # MySQL recalculates an omitted max at startup, even if it matched baseline.
 if 'innodb_io_capacity' in values:
  values['innodb_io_capacity_max']=full['innodb_io_capacity_max']
 if 'innodb_write_io_threads' in values:values['innodb_doublewrite_pages']=full['innodb_doublewrite_pages']
 def bit(v):return ('OFF','ON')[v]
 flags=','.join(k[len(OP):]+'='+bit(v).lower() for k,v in sorted(values.items()) if k in SW)
 lines=[k+' = '+(bit(v) if k in BOOL else str(v)) for k,v in sorted(values.items()) if k not in SW]
 if flags:lines.append('optimizer_switch = '+flags)
 return '[mysqld]\n'+'\n'.join(lines)+'\n'
def route(k):
 if k.startswith(OP) or k.startswith(('optimizer_','eq_range_','range_optimizer','max_seeks','max_length_for_sort')):return 'query/optimizer'
 if k in ('sort_buffer_size','join_buffer_size','read_buffer_size','read_rnd_buffer_size','tmp_table_size','max_heap_table_size','temptable_max_ram','temptable_max_mmap'):return 'query+global/workspace'
 if k.startswith(('innodb_log','innodb_redo','innodb_flush_log','innodb_commit','sync_binlog','binlog_')):return 'transaction+global/log'
 if k.startswith(('innodb_thread','innodb_sync','innodb_spin','innodb_adaptive_max','innodb_concurrency','innodb_lock','innodb_deadlock')):return 'transaction+global/contention'
 if k.startswith(('innodb_adaptive_hash','innodb_old_blocks','innodb_buffer_pool','innodb_read_ahead','innodb_random_read')):return 'query+global/cache'
 if k.startswith(('innodb_lru_scan','innodb_flush','innodb_io','innodb_purge','innodb_page_clean','innodb_dirty','innodb_max_dirty','innodb_adaptive_flush','innodb_read_io','innodb_write_io','innodb_doublewrite','innodb_change_buffer')):return 'global/background'
 if k.startswith(('thread_cache','table_open','table_definition','max_connections')):return 'global/capacity'
 return 'unclassified'
def norm(s):return ' '.join(str(s or '').split())
def compact(bounds):
 data=json.loads((STATE/'mysql_knobs.json').read_text())['variables']
 out={}
 for k in sorted(bounds):
  if k in SW:out[k]=[route(k),'session/global',FLAGS[k[len(OP):]]];continue
  r=data[k]
  desc=r['description'] or r['gptuner'] or ''
  if not desc or r['mode'] not in ('dynamic','startup'):raise ValueError('Unverified '+k)
  out[k]=[r['role'],r['mode'],desc[:300]+(' Supplement (GPTuner, advisory only): '+r['gptuner'][:150] if r['gptuner'] else '')]
 return out

def build():
 props=json.loads((STATE/'mysql8docs/properties.json').read_text())
 gpt=SRC/'GPTuner'
 hints=json.loads((gpt/'src/demo/structured_knowlegde_mysql.json').read_text())
 diag={r['variable_name']:r['category'] for r in csv.DictReader(open(SRC/'DiagTune/resources/mysql_knobs_global.csv'))}
 version=sql('SELECT VERSION()')[0][0]
 assert version.startswith('8.0.')
 rows={}
 for k,lo,hi in sql("SELECT LOWER(variable_name),COALESCE(min_value,'-'),COALESCE(max_value,'-') FROM performance_schema.variables_info"):
  r={j:norm(v) for j,v in props.get(k,{}).items()}
  f=gpt/'knowledge_collection/mysql/knowledge_sources/gpt'/(k+'.txt')
  mode='unverified'
  if r.get('dynamic')=='Yes':mode='dynamic'
  elif r.get('dynamic')=='No':
   mode='startup' if 'Yes' in [r.get('option_file'),r.get('cli')] else 'readonly_or_internal'
  r.update(name=k,role=route(k),mode=mode,instance_min=lo,instance_max=hi,diagtune=diag.get(k,''),gptuner=norm(f.read_text()) if f.exists() else '',gptuner_hints={j:v for j,v in hints.get(k,{}).items() if v is not None},description=r.get('description',''))
  if r.get('type')=='Boolean':r.update(instance_min='0',instance_max='1')
  if version.startswith('8.0.46') and not r['description']:
   src={
   'optimizer_max_subgraph_pairs':(2997,'Sets the hypergraph search simplification threshold. Ignored by the legacy join optimizer.'),
   'secondary_engine_cost_threshold':(6611,'Cost threshold used in deciding whether to offload a query to a secondary engine.'),
   'show_create_table_skip_secondary_engine':(6821,'Controls display of secondary engine metadata in SHOW CREATE TABLE.'),
   'use_secondary_engine':(6575,'Controls eligibility for secondary engine execution.')}
   if k in src:
    n,r['description']=src[k]
    r['source_code']='https://github.com/mysql/mysql-server/blob/mysql-8.0.46/sql/sys_vars.cc#L'+str(n)
    if k=='optimizer_max_subgraph_pairs':r.update(mode='dynamic',scope='Global, Session',dynamic='Yes',type='Integer')
  rows[k]=r
 print(version,len(rows),Counter(r['mode'] for r in rows.values()),'described',sum(bool(r['description']) for r in rows.values()),'GPTuner',sum(bool(r['gptuner']) for r in rows.values()))
 print('missing',[k for k,r in rows.items() if not r['description']][:45])
 (STATE/'mysql_knobs.json').write_text(json.dumps(dict(version=version,variables=rows),indent=1,sort_keys=True))
if __name__=='__main__':build()
