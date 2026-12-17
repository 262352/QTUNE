"""Interval telemetry; do not subtract cumulative percentile estimates."""
from collections import defaultdict
from hashlib import sha256
from time import monotonic
import subprocess
from core import sql

def capture(db):
    if db not in ('tpcc','qttwitter'):
        raise ValueError('Unsupported schema')
    result={'t':monotonic(),'missing':[]}
    def read(name,stmt):
        try:return sql(stmt)
        except (subprocess.SubprocessError,OSError):
            result['missing'].append(name)
            return []
    result['status']={k.lower():int(v) for k,v in read('status',"""SHOW GLOBAL STATUS WHERE Variable_name IN
        ('Innodb_buffer_pool_pages_flushed','Innodb_buffer_pool_pages_dirty','Innodb_data_fsyncs',
        'Innodb_redo_log_current_lsn','Innodb_redo_log_checkpoint_lsn','Innodb_redo_log_flushed_to_disk_lsn',
        'Innodb_data_pending_writes','Innodb_data_pending_fsyncs')""") if v.isdigit()}
    result['files']={name.split('/')[-1]:[int(n),int(ps),int(size)] for name,n,ps,size in
        read('files',"""SELECT event_name,count_write,sum_timer_write,sum_number_of_bytes_write
        FROM performance_schema.file_summary_by_event_name WHERE event_name IN
        ('wait/io/file/sql/binlog','wait/io/file/innodb/innodb_data_file','wait/io/file/innodb/innodb_log_file')""")}
    result['hash']={name:int(n) for name,n in read('hash', '''SELECT name,count FROM information_schema.innodb_metrics
        WHERE status='enabled' AND name IN ('adaptive_hash_searches','adaptive_hash_searches_btree')''')}
    latch=read('latch', '''SELECT w.sum_timer_wait FROM performance_schema.events_waits_summary_global_by_event_name w
        JOIN performance_schema.setup_instruments i ON i.name=w.event_name
        WHERE i.name='wait/synch/sxlock/innodb/btr_search_latch' AND i.enabled='YES' AND i.timed='YES' ''')
    if latch:result['latch_ps']=int(latch[0][0])
    else:result['missing'].append('hash_latch_timing')
    hist=defaultdict(int)
    for raw,upper,n in read('histogram',f"""SELECT d.digest_text,b.bucket_timer_high,b.count_bucket
        FROM performance_schema.events_statements_histogram_by_digest b JOIN
        performance_schema.events_statements_summary_by_digest d USING (schema_name,digest)
        WHERE b.schema_name='{db}' AND b.count_bucket>0 AND d.digest_text IS NOT NULL"""):
        text=' '.join(raw.lower().replace(chr(96),'').split())
        if text.startswith('insert into '):text=text.removesuffix(' /* , ... */')
        key='commit' if text.startswith('commit') else sha256(text.encode()).hexdigest()[:12]
        hist[key,int(upper)]+=int(n)
    result['hist']=dict(hist)
    return result

def diff(a,b,rows):
    elapsed=max(b['t']-a['t'],.001)
    ret=dict(window_s=round(elapsed,3),missing=sorted(set(a['missing']+b['missing'])),files={},tails={})
    if 'latch_ps' in a and b.get('latch_ps',-1)>=a['latch_ps']:
        ret['hash_latch_wait_ms']=(b['latch_ps']-a['latch_ps'])/1e9
    for k,n in b.get('hash',{}).items():
        if k in a.get('hash',{}) and n>=a['hash'][k]:ret[k+'_per_s']=round((n-a['hash'][k])/elapsed,3)
    for name,values in b['files'].items():
        if name not in a['files']:continue
        n,ps,size=[x-y for x,y in zip(values,a['files'][name])]
        if min(n,ps,size)<0:continue
        ret['files'][name]=dict(writes=n,write_ms=round(ps/1e9,4),
            mean_write_ms=round(ps/n/1e9,5) if n else None,bytes=size)
    for label,k in [('pages_flushed','buffer_pool_pages_flushed'),('data_fsyncs','data_fsyncs'),
                    ('redo_generated_bytes','redo_log_current_lsn'),('checkpoint_advanced_bytes','redo_log_checkpoint_lsn')]:
        key='innodb_'+k
        if key in a['status'] and key in b['status']:
            delta=b['status'][key]-a['status'][key]
            if delta>=0:ret[label+'_per_s']=round(delta/elapsed,3)
    for phase,snap in [('start',a),('end',b)]:
        s=snap['status']
        v={k:s.get('innodb_'+k) for k in ['buffer_pool_pages_dirty','data_pending_writes','data_pending_fsyncs']}
        for tag,kind in [('checkpoint_age_bytes','checkpoint'),('unflushed_redo_bytes','flushed_to_disk')]:
            now=s.get('innodb_redo_log_current_lsn')
            old=s.get('innodb_redo_log_'+kind+'_lsn')
            if now is not None and old is not None and now>=old:v[tag]=now-old
        ret[phase]=v
    if 'histogram' in ret['missing']:return ret
    bins=defaultdict(list)
    for key in sorted(a['hist'].keys()|b['hist'].keys()):
        bins[key[0]].append((key[1],b['hist'].get(key,0)-a['hist'].get(key,0)))
    for name in {'commit'}|{r['id'] for r in rows}:
        items=bins[name]
        n=sum(c for _,c in items)
        if n<20 or any(c<0 for _,c in items):continue
        count=0
        obj={'samples':n}
        for high,c in items:
            count+=c
            for q in (95,99):
                if count*100>=q*n and high<2**63:
                    obj.setdefault('p%d_upper_ms'%q,round(high/1e9,5))
        ret['tails'][name]=obj
    return ret
