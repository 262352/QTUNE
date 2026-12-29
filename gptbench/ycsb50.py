"""Run only GPTuner on the 5M-row YCSB snapshot, independent of paired60."""
import fcntl,os,shutil,signal,sys,time,traceback
import pymysql
import paired_queue as q
import paired_metrics as m
from core import sql,save
from ycsb50_setup import P,DB
from upstream import read
g=q.g
UNIT=128*2**20
BASE=8*UNIT
CAP=16*2**30
def prepare():
    if (P/'bounds.json').exists():return
    tmp=P/'metadata'
    tmp.mkdir(exist_ok=True)
    b=q.native_limits.prepare(tmp,g.KG,g.names(),clients=32)
    assert b['budget']>=CAP
    b.update(chunk=UNIT,poolcap=CAP)
    root=tmp/'knowledge_collection/mysql'
    meta=root/'knob_info/system_view.json'
    info=read(meta)
    info[g.POOL].update(min_val=str(UNIT),max_val=str(CAP),reset_val=str(BASE))
    save(meta,info)
    normal=root/'structured_knowledge/normal/innodb_buffer_pool_size.json'
    rec=read(normal)
    rec.update(min_value=str(UNIT),max_value=str(CAP))
    save(normal,rec)
    (tmp/'knowledge_collection').rename(P/'knowledge_collection')
    save(P/'bounds.json',b)
def restore(n,rep):
    ready=read(P/'ready.json')
    assert ready['count']==5000000
    assert not sql('show replicas') and not sql('show replica status')
    with pymysql.connect(user='root',unix_socket='/var/run/mysqld/mysqld.sock',
        database=DB,autocommit=True,read_timeout=1500) as db,db.cursor() as cur:
        # Only local disposable copies are exempt from binlogging. This connection
        # closes before restart. Verify full logging for each measured workload.
        cur.execute('SET SESSION sql_log_bin=0')
        cur.execute('SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED')
        cur.execute('truncate table usertable')
        count=0
        for i in range(ready['lo'],ready['hi']+1,100000):
            cur.execute('insert into usertable select * from seed where ycsb_key >= %s and ycsb_key < %s order by ycsb_key',(i,i+100000))
            count+=cur.rowcount
            if count%500000==0:q.log(workload='ycsb',method='gpt',round=n,repeat=rep,state='restore',rows=count)
        assert count==5000000
        cur.execute('analyze table usertable')
        assert cur.fetchall()[-1][-1]=='OK'
def clean():
    g.restart()
    v=dict(sql('show global variables'))
    g.verify(v)
    assert int(v[g.POOL])==BASE and int(v['innodb_buffer_pool_instances'])*int(v['innodb_buffer_pool_chunk_size'])==UNIT
    assert all(v[k]=='OFF' for k in ['innodb_buffer_pool_load_at_startup','innodb_buffer_pool_dump_at_shutdown'])
    assert v['log_bin']=='ON' and sql('select @@session.sql_log_bin')[0][0]=='1'
    return v
def trial(w,method,n,c,repeat):
    assert w=='ycsb' and method=='gpt'
    if shutil.disk_usage('/var/lib/mysql').free<9*2**30:raise RuntimeError('low disk')
    args=dict(workload=w,method=method,round=n,repeat=repeat)
    q.log(**args,state='restore')
    # Clear dynamic settings that could impede restoration, especially dirty-page targets.
    if dict(sql('show global variables'))['innodb_max_dirty_pages_pct']!=read(P/'defaults.json')['innodb_max_dirty_pages_pct']:
        clean()
    restore(n,repeat)
    q.log(**args,state='restart')
    v=clean()
    if c:
        assert UNIT<=c[g.POOL]<=CAP and len(c)==38
        db=g.Database(w)
        db.planned=c
        db._connect()
        try:
            for k,x in c.items():db.set_knob(k,x)
            db.reconfigure()
            v.update(db.actual)
        finally:db._disconnect()
    before=q.metrics()
    q.log(**args,state='benchmark',pool_mib=int(v[g.POOL])//2**20)
    result=m.ycsb(P,32,120)
    result.update(cost=-result['rate'],metric=q.metrics(),before=before,actual={k:v[k] for k in g.names()})
    return result
def main():
    os.umask(0o077)
    guard=(P/'queue.lock').open('a')
    fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
    q.P=g.D=P
    q.N=50
    q.CLIENTS['ycsb']=32
    q.trial=trial
    lock=(q.STATE/'online.lock').open('a')
    q.log(state='waiting for seed')
    fcntl.flock(lock,fcntl.LOCK_EX)
    assert (P/'ready.json').exists()
    override=g.OLD.with_name('zz-zz-ycsb50.cnf')
    held=g.OLD.with_suffix('.ycsb50-held')
    assert g.OLD.is_file() and not held.exists() and not override.exists()
    assert not any(g.OLD.parent.glob('zz-zz-*.cnf'))
    assert not int(sql("select count(*) from information_schema.processlist where command!='Daemon' and id!=connection_id()")[0][0])
    signal.signal(signal.SIGTERM,lambda *_:sys.exit(143))
    try:
        q.log(state='prepare')
        g.OLD.rename(held)
        override.write_text('[mysqld]\nconnect_timeout=120\ninnodb_buffer_pool_size=1G\ninnodb_buffer_pool_instances=1\ninnodb_buffer_pool_chunk_size=128M\ninnodb_buffer_pool_load_at_startup=OFF\ninnodb_buffer_pool_dump_at_shutdown=OFF\n')
        override.chmod(0o644)
        v=clean()
        defaults={k:v[k] for k in g.names()}
        if (P/'defaults.json').exists():assert defaults==read(P/'defaults.json')
        else:save(P/'defaults.json',defaults)
        prepare()
        q.execute('ycsb','gpt')
    finally:
        signal.signal(signal.SIGTERM,signal.SIG_IGN)
        if held.is_file() and not g.OLD.exists():
            override.unlink(missing_ok=True)
            held.rename(g.OLD)
            g.restart()
    q.log(state='finished')
if __name__=='__main__':
    try:main()
    except BaseException as e:
        if (P/'status.json').exists() and read(P/'status.json')['pid']==os.getpid():
            q.log(state='stopped',last=read(P/'status.json'),error=type(e).__name__)
        raise
