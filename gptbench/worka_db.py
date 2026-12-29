"""Dedicated Workload A MySQL. Never restart or reconfigure the shared service."""
import os,subprocess as sp,time,shutil,secrets,tempfile,fcntl,signal,json
from pathlib import Path
from core import STATE,sql,save
P=STATE/'ycsbA50'
HOME=Path('/var/tmp/odtune-ycsba50')
SOCK=HOME/'mysql.sock'
PORT=13316
CNF=HOME/'my.cnf'
DB='ycsba'
os.umask(0o077)
P.mkdir(exist_ok=True)
os.environ['QTUNE_MY_CNF']=str(P/'client.cnf')
def owned(path):
    shutil.chown(path,user='mysql',group='mysql')
def lock():
    f=(STATE/'online.lock').open('a')
    fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
    return f
def call(*flags):
    with (P/'service.log').open('a') as out:
        sp.run(['mysqld','--defaults-file='+str(CNF),*flags],stdout=out,stderr=sp.STDOUT,check=True,timeout=900)
def start():
    assert not SOCK.exists() and shutil.disk_usage(HOME).free>25*2**30
    call('--daemonize')
    assert sql('select @@port,@@innodb_page_size,@@socket')[0]==[str(PORT),'32768',str(SOCK)]
def stop():
    assert sql('select @@socket')[0][0]==str(SOCK)
    sp.run(['mysqladmin','--defaults-file='+str(P/'client.cnf'),'shutdown'],timeout=900,check=True)
    for _ in range(120):
        if not SOCK.exists() and not (HOME/'mysql.pid').exists():return
        time.sleep(1)
    raise RuntimeError('shutdown incomplete')
def init():
    HOME.mkdir(mode=0o700)
    owned(HOME)
    CNF.write_text(f"""[mysqld]
user=mysql
datadir={HOME}/data
socket={SOCK}
pid-file={HOME}/mysql.pid
log-error={HOME}/error.log
bind-address=127.0.0.1
port={PORT}
mysqlx=OFF
secure-file-priv=NULL
plugin-load-add=auth_socket.so
innodb-page-size=32768
innodb-buffer-pool-size=1G
innodb-buffer-pool-instances=1
innodb-buffer-pool-chunk-size=128M
innodb-buffer-pool-load-at-startup=OFF
innodb-buffer-pool-dump-at-shutdown=OFF
innodb-redo-log-capacity=1G
innodb-flush-log-at-trx-commit=1
innodb-doublewrite=ON
sync-binlog=1
log-bin=odtbin
binlog-expire-logs-seconds=1800
max-binlog-size=100M
connect-timeout=120
""")
    owned(CNF)
    (P/'client.cnf').write_text(f'[client]\nprotocol=socket\nsocket={SOCK}\nuser=root\n')
    print('initializing',flush=True)
    call('--initialize-insecure')
    call('--daemonize','--skip-networking')
    sql("ALTER USER 'root'@'localhost' IDENTIFIED WITH auth_socket")
    stop()
    start()
    pwd=secrets.token_hex(22)
    (P/'bench.key').write_text(pwd)
    sql('create database ycsba')
    sql("create user 'worka'@'127.0.0.1' identified by '"+pwd+"'")
    fields=','.join(f'field{i} varchar(1000) CHARACTER SET ascii NOT NULL' for i in range(1,11))
    sql(f'create table ycsba.usertable(ycsb_key int primary key,{fields}) engine=innodb row_format=dynamic')
    sql("grant select,update on ycsba.usertable to 'worka'@'127.0.0.1'")
    (P/'init.done').touch()
def load():
    import pymysql
    with pymysql.connect(user='root',unix_socket=str(SOCK),database=DB,autocommit=True,read_timeout=7200) as db,db.cursor() as cur:
        cur.execute('select coalesce(max(ycsb_key)+1,0) from usertable')
        lo=cur.fetchone()[0]
        assert lo%10000==0
        cur.execute('set session cte_max_recursion_depth=11000')
        for i in range(lo,500000,10000):
            fields=','.join("left(repeat(sha2(concat(k,':',"+str(j)+"),256),16),1000)" for j in range(10))
            cur.execute(f'insert into usertable with recursive seq(k) as (select {i} union all select k+1 from seq where k<{i+9999}) select k,{fields} from seq')
            assert cur.rowcount==10000
            print('loaded',i+10000,flush=True)
        cur.execute('analyze table usertable')
        cur.fetchall()
        checks=' and '.join(f'octet_length(field{i})=1000' for i in range(1,11))
        cur.execute('select count(*),min(ycsb_key),max(ycsb_key),sum('+checks+') from usertable')
        got=list(map(int,cur.fetchone()))
        assert got==[500000,0,499999,500000],got
        save(P/'ready.json',dict(rows=got[0],first=got[1],last=got[2],valid_lengths=got[3],payload=5000000000))
        print('verified',got,flush=True)
if __name__=='__main__':
    guard=lock()
    if not HOME.exists():init()
    assert (P/'init.done').exists()
    if not SOCK.exists():start()
    if not (P/'ready.json').exists():load()
