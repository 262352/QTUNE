from pathlib import Path
import xml.etree.ElementTree as E
import subprocess, tempfile, os, sys, fcntl
from core import sql,STATE
D=STATE/'gpt100'
HOME=Path('/opt/dtune/benchbase')
def bb(w,cfg,tmp,load,log):
    cmd=['java','-Xms256m','-Xmx2g','-jar','benchbase.jar','-b',w,'-c',str(cfg),'--create='+str(load).lower(),'--load='+str(load).lower(),'--execute='+str(not load).lower(),'-d',str(tmp)]
    with log.open('w') as f:
        subprocess.run(cmd,cwd=HOME,stdout=f,stderr=subprocess.STDOUT,check=True,timeout=7200 if load else 310)
def setup(w):
    db='gpt'+w
    cfg=D/(w+'.xml')
    if cfg.exists() or sql(f"select schema_name from information_schema.schemata where schema_name='{db}'"): raise RuntimeError('exists '+db)
    ref=E.parse('/opt/dtune/tpcc.local.xml')
    assert ref.findtext('username')=='dtune' and ref.findtext('url').startswith('jdbc:mysql://127.0.0.1:3306/tpcc')
    doc=E.parse(HOME/f'config/mysql/sample_{w}_config.xml')
    for key in ('username','password','isolation'):doc.find(key).text=ref.findtext(key)
    doc.find('url').text=ref.findtext('url').replace('/tpcc','/'+db,1)
    doc.find('scalefactor').text={'smallbank':'1','ycsb':'1000','tpch':'1'}[w]
    if w!='tpch':
        doc.find('terminals').text='10'
        doc.find('works/work/time').text='120'
        doc.find('works/work/rate').text='unlimited'
    if doc.find('loaderthreads') is None:E.SubElement(doc.getroot(),'loaderthreads').text='4'
    sql('CREATE DATABASE '+db)
    def priv(action,perms,link):
        sql(f"{action} {perms} ON {db}.* {link} 'dtune'@'localhost'")
    ddl='CREATE,DROP,INDEX,ALTER,REFERENCES'
    priv('GRANT','SELECT,INSERT,UPDATE,DELETE,'+ddl,'TO')
    doc.write(cfg)
    try:
        with tempfile.TemporaryDirectory() as tmp:bb(w,cfg,tmp,True,D/(w+'.load.log'))
    finally:priv('REVOKE',ddl,'FROM')
    print(w,sql(f"select table_name,table_rows from information_schema.tables where table_schema='{db}'"),flush=True)
    (D/(w+'.ready')).touch()
if __name__=='__main__':
    os.umask(0o077)
    lock=(STATE/'online.lock').open('a')
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    for w in sys.argv[1:]:
        assert w in ['smallbank','ycsb','tpch']
        try:setup(w)
        except Exception as e:print(w,str(e),flush=True)
