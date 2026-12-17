"""Initialize only an absent, dedicated Twitter schema."""
from probe import STATE
from core import sql
import os,subprocess,tempfile
from pathlib import Path
import xml.etree.ElementTree as ET
HOME=Path('/opt/dtune/benchbase')
DB='qttwitter'
CFG=STATE/'twitter.private.xml'
SF=10

def setup():
    os.umask(0o077)
    if CFG.exists() or sql("select schema_name from information_schema.schemata where schema_name='qttwitter'"):
        raise RuntimeError('Twitter already exists')
    ref=ET.parse('/opt/dtune/tpcc.local.xml')
    assert ref.findtext('username')=='dtune' and ref.findtext('url').startswith('jdbc:mysql://127.0.0.1:3306/tpcc')
    doc=ET.parse(HOME/'config/mysql/sample_twitter_config.xml')
    for field in ('username','password','isolation'):
        doc.find(field).text=ref.findtext(field)
    doc.find('url').text=ref.findtext('url').replace('/tpcc','/'+DB,1)
    doc.find('terminals').text='10'
    doc.find('scalefactor').text=str(SF)
    doc.find('works/work/time').text='120'
    doc.find('works/work/rate').text='unlimited'
    ET.SubElement(doc.getroot(),'loaderthreads').text='4'
    dest=STATE/'twitter-tweetids.dat'
    with (HOME/doc.findtext('tracefile')).open() as src,dest.open('x') as dst:
        for line in src:dst.write(str((int(line)-1)%(20000*SF)+1)+'\n')
    doc.find('tracefile').text=str(dest)
    sql("CREATE DATABASE qttwitter")
    sql("GRANT SELECT,INSERT,UPDATE,DELETE,CREATE,DROP,INDEX,ALTER,REFERENCES ON qttwitter.* TO 'dtune'@'localhost'")
    doc.write(CFG)
    with tempfile.TemporaryDirectory() as tmp,(STATE/'twitter-setup.log').open('w') as log:
        subprocess.run(['java','-Xmx2g','-jar','benchbase.jar','-b','twitter','-c',str(CFG),'--create=true','--load=true','--execute=false','-d',tmp],cwd=HOME,stdout=log,stderr=subprocess.STDOUT,timeout=600,check=True)
    sql("REVOKE UPDATE,DELETE,CREATE,DROP,INDEX,ALTER,REFERENCES ON qttwitter.* FROM 'dtune'@'localhost'")
    print(sql('select (select count(*) from qttwitter.user_profiles),(select count(*) from qttwitter.tweets),(select count(*) from qttwitter.follows)'))
if __name__=='__main__':setup()
