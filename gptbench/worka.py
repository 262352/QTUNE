"""GPTuner 30+20 on the isolated fixed-cardinality DiagTune-style workload."""
import json,os,re,sys,time,signal,subprocess as sp,xml.etree.ElementTree as ET
from worka_db import P,SOCK,PORT,DB,start,stop,lock,save,sql
import paired_metrics as m, paired_queue as q
from upstream import read,append
from datasets import HOME as BB
g=q.g
UNIT=128*2**20
BASE=8*UNIT
CAP=16*2**30
def prepare():
    if (P/'bounds.json').exists():return
    tmp=P/'metadata'
    tmp.mkdir(exist_ok=True)
    b=q.native_limits.prepare(tmp,g.KG,g.names(),clients=64)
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

def configure():
    doc=ET.parse(q.STATE/'paired60/ycsb.xml')
    for tag,value in [('url',f'jdbc:mysql://127.0.0.1:{PORT}/{DB}?allowPublicKeyRetrieval=true&sslMode=DISABLED&connectTimeout=120000'),('username','worka'),('password',(P/'bench.key').read_text()),('scalefactor','500'),('terminals','64'),('works/work/time','120'),('works/work/warmup','30'),('works/work/rate','unlimited'),('works/work/weights','50,0,0,50,0,0'),('isolation','TRANSACTION_SERIALIZABLE')]:
        doc.find(tag).text=value
    doc.write(P/'ycsb.xml')
    assert (P/'classes/com/oltpbenchmark/benchmarks/ycsb/YCSBWorker.class').exists()
def bench(w,cfg,tmp,load,log):
    assert not load and w=='ycsb'
    cmd=['java','-Xms256m','-Xmx2g','-cp',f'{P}/classes:{BB}/benchbase.jar:{BB}/lib/*','com.oltpbenchmark.DBWorkload','-b',w,'-c',str(cfg),'--create=false','--load=false','--execute=true','-d',tmp]
    with log.open('w') as out:sp.run(cmd,stdout=out,stderr=sp.STDOUT,cwd=BB,timeout=560,check=True)
def connect(self,db=None):
    self._disconnect()
    self.connection=g.mysql.connector.connect(unix_socket=str(SOCK),user='root',autocommit=True)
    return True
def stats():
    return {k:int(v) for k,v in sql("select name,count from information_schema.innodb_metrics where status='enabled'")}
def trial(w,method,n,c,repeat):
    args=dict(workload=w,method=method,round=n,repeat=repeat)
    q.log(**args,state='restart')
    if SOCK.exists():stop()
    start()
    v=dict(sql('show global variables'))
    g.verify(v)
    assert int(v['innodb_redo_log_capacity'])==BASE and int(v['innodb_page_size'])==32768
    assert int(v[g.POOL])==BASE and v['log_bin']=='ON' and v['innodb_buffer_pool_load_at_startup']=='OFF'
    assert sql('select min(ycsb_key),max(ycsb_key) from ycsba.usertable')[0]==['0','499999']
    if c:
        assert len(c)==38 and UNIT<=c[g.POOL]<=CAP
        db=g.Database(w)
        db.planned=c
        db._connect()
        try:
            for k,x in c.items():db.set_knob(k,x)
            db.reconfigure()
            v.update(db.actual)
        finally:db._disconnect()
    before=stats()
    q.log(**args,state='benchmark',pool_mib=int(v[g.POOL])//2**20)
    result=m.ycsb(P,64,120)
    text=(P/'bench.log').read_text(errors='replace')
    keys=json.loads(re.search(r'KEY_DECILES (\[[^\n]+\])',text).group(1))
    counts=[int(re.search(r'procedures\.'+name+r'/\d+\s+\[\s*(\d+)\]',text).group(1)) for name in ('ReadRecord','UpdateRecord')]
    assert sum(keys)==sum(counts) and min(counts)>0
    result.update(cost=-result['rate'],metric=stats(),before=before,actual={k:v[k] for k in g.names()},keys=keys,read_update=counts,score=result['rate']/result['p95_ms'])
    append(P/'samples.jsonl',dict(**args,**result))
    q.log(**args,state='measured',tps=result['rate'],p95=result['p95_ms'],read_update=counts,keys=keys)
    return result
def main():
    guard=lock()
    assert read(P/'ready.json')['valid_lengths']==500000
    q.P=g.D=P
    q.N=50
    q.CLIENTS['ycsb']=64
    g.Database._connect=connect
    q.trial=trial
    m.bb=bench
    configure()
    q.log(state='preparing')
    if not SOCK.exists():start()
    prepare()
    signal.signal(signal.SIGTERM,lambda *_:sys.exit(143))
    try:q.execute('ycsb','gpt')
    finally:
        signal.signal(signal.SIGTERM,signal.SIG_IGN)
        if SOCK.exists():stop()
    q.log(state='finished')
if __name__=='__main__':
    try:main()
    except BaseException as e:
        if (P/'status.json').exists() and read(P/'status.json')['pid']==os.getpid():
            q.log(state='stopped',last=read(P/'status.json'),error=type(e).__name__)
        raise
