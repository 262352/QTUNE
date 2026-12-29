"""Load an independent 5M-row BenchBase seed. Trials never write to this table."""
from datasets import E,bb
from core import STATE,sql,save
import tempfile,fcntl,os
P=STATE/'ycsb50'
DB='qycsb50'
def setup():
    os.umask(0o077)
    P.mkdir(exist_ok=True)
    lock=(STATE/'online.lock').open('a')
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    assert not sql(f"select schema_name from information_schema.schemata where schema_name='{DB}'")
    doc=E.parse(STATE/'paired60/ycsb.xml')
    assert '/paired60ycsb' in doc.findtext('url')
    doc.find('url').text=doc.findtext('url').replace('/paired60ycsb','/'+DB,1)
    for name,val in [('scalefactor','5000'),('terminals','32'),('isolation','TRANSACTION_SERIALIZABLE'),('works/work/time','120'),('works/work/warmup','30'),('works/work/rate','unlimited')]:
        doc.find(name).text=val
    assert doc.findtext('works/work/weights')=='50,5,15,10,10,10'
    cfg=P/'ycsb.xml'
    doc.write(cfg)
    sql('CREATE DATABASE '+DB)
    ddl='SELECT,INSERT,UPDATE,DELETE,CREATE,DROP,INDEX,ALTER,REFERENCES'
    role=" 'dtune'@'localhost'"
    sql('GRANT '+ddl+' ON '+DB+'.* TO'+role)
    try:
        with tempfile.TemporaryDirectory() as tmp:bb('ycsb',cfg,tmp,True,P/'load.log')
    finally:sql('REVOKE '+ddl+' ON '+DB+'.* FROM'+role)
    sql('rename table '+DB+'.usertable to '+DB+'.seed')
    sql('create table '+DB+'.usertable like '+DB+'.seed')
    sql('GRANT SELECT,INSERT,UPDATE,DELETE ON '+DB+'.usertable TO'+role)
    sql('analyze table '+DB+'.seed')
    count,lo,hi=map(int,sql('select count(*),min(ycsb_key),max(ycsb_key) from '+DB+'.seed')[0])
    assert count==5000000
    print(count,lo,hi,flush=True)
    save(P/'ready.json',dict(count=count,lo=lo,hi=hi))
if __name__=='__main__':setup()
