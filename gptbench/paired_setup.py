"""Fresh paired MySQL schemas. Do not alter the previous benchmark tables."""
from datasets import D,E,HOME,bb
from core import sql,STATE,save
import tempfile,os,fcntl
from pathlib import Path
P=STATE/'paired60'
def prepare():
    P.mkdir(mode=0o700,exist_ok=True)
    for w,sf,t in [('ycsb','100',16),('tpch','0.1',1)]:
        key='paired60'+w
        if (P/(w+'.ready')).exists():continue
        doc=E.parse(D/(w+'.xml'))
        doc.find('url').text=doc.findtext('url').replace('/gpt'+w,'/'+key,1)
        assert '/'+key in doc.findtext('url')
        for name,value in [('terminals',str(t)),('scalefactor',sf),('isolation','TRANSACTION_SERIALIZABLE'),('randomSeed','0')]:
            node=doc.find(name)
            if node is None:node=E.SubElement(doc.getroot(),name)
            node.text=value
        if w=='ycsb':
            doc.find('works/work/weights').text='50,5,15,10,10,10'
            doc.find('works/work/time').text='60'
            doc.find('works/work/rate').text='unlimited'
            wk=doc.find('works/work')
            if wk.find('warmup') is None:E.SubElement(wk,'warmup')
            wk.find('warmup').text='15'
        cfg=P/(w+'.xml')
        doc.write(cfg)
        sql('CREATE DATABASE '+key)
        role=" 'dtune'@'localhost'"
        ddl='CREATE,DROP,INDEX,ALTER,REFERENCES'
        sql('GRANT SELECT,UPDATE,INSERT,DELETE,'+ddl+' ON '+key+'.* TO'+role)
        try:
            with tempfile.TemporaryDirectory() as tmp:bb(w,cfg,tmp,True,P/(w+'.load.log'))
        finally:sql('REVOKE '+ddl+' ON '+key+'.* FROM'+role)
        print(w,sql('show tables from '+key),flush=True)
        if w=='ycsb':
            assert sql('select count(*) from '+key+'.usertable')[0][0]=='100000'
            sql('create database paired60seed')
            sql('create table paired60seed.usertable like paired60ycsb.usertable')
            sql('insert into paired60seed.usertable select * from paired60ycsb.usertable')
        (P/(w+'.ready')).touch()
if __name__=='__main__':
    os.umask(0o077)
    guard=(STATE/'online.lock').open('a')
    fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
    prepare()
