"""Live BenchBase Twitter profiling. Query labels are tied to the pinned procedures."""
import re,os,hashlib
from probe import templates,bind
from prepare_twitter import DB,CFG,SF
from core import sql,signature
from adaptive import pymysql,schema,encode,cluster,Counter,median

def records():
    return templates()['twitter']

def workload():
    known={signature(r['sql']) for r in records()}
    result={}
    for raw,*vals in sql("""SELECT digest_text,count_star,sum_timer_wait,sum_rows_examined,
            sum_created_tmp_disk_tables,sum_sort_merge_passes,sum_no_index_used
            FROM performance_schema.events_statements_summary_by_digest
            WHERE schema_name='qttwitter' AND count_star>0 AND digest_text IS NOT NULL"""):
        text=' '.join(raw.lower().replace(chr(96),'').split())
        if signature(text) not in known:continue
        key=hashlib.sha256(text.encode()).hexdigest()[:12]
        counts={k:int(x)+result.get(key,{}).get(k,0) for k,x in zip('calls ps examined tmp_disk sort_merges no_index'.split(),vals)}
        result[key]=dict(id=key,sql=text,**counts)
    if not result:raise ValueError('No recorded Twitter operations')
    return list(result.values())

def profile():
    data={}
    with pymysql.connect(unix_socket=os.getenv('QTUNE_SOCKET','/var/run/mysqld/mysqld.sock'),
        user=os.getenv('QTUNE_USER','root'),db=DB,autocommit=True,read_default_file=os.getenv('QTUNE_MY_CNF')) as conn,conn.cursor() as c:
        meta=schema(c)
        for name,n in [('user_profiles',SF*500),('tweets',SF*20000)]:
            c.execute('SELECT COUNT(*) FROM '+name)
            if c.fetchone()[0]!=n:raise RuntimeError('Unexpected Twitter scale')
        for j,r in enumerate(records(),1):
            q=r['sql']
            variants=[encode(c,bind(q,i),meta) for i in (1,7,31)]
            stat={k:median(v['stat'][k] for v in variants if k in v['stat']) for k in sorted(set().union(*(v['stat'] for v in variants)))}
            counts=sum((v['wl'] for v in variants),Counter())
            data[f'W{j:02}']=dict(signature=list(signature(q)),wl=counts,stat=stat,variants=variants)
    return dict(rows=data,**cluster(data))

if __name__=='__main__':
    import trial
    p=profile();ids,groups=trial.mapping(p,workload())
    assert set(ids.values())==set(p['rows'])
    print(p['groups'],len(ids))
