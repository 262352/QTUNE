from pathlib import Path
import csv, tarfile, io, re, time, threading, concurrent.futures, statistics, math, random, subprocess, os
from core import STATE, ROOT, sql
D=STATE/"gpt100"
SRC=ROOT/"sources/GPTuner"
JOB=D/'join-order-benchmark-master'
def download():
    f=D/'imdb.tgz'
    for i in range(30):
        if f.exists() and f.stat().st_size==1263193115:
            subprocess.run(['gzip','-t',str(f)],check=True)
            (D/'archive.ready').touch()
            return
        subprocess.run(['curl','--max-time','14400','--speed-limit','500','--speed-time','90','-fsSL','-C','-','https://event.cwi.nl/da/job/imdb.tgz','-o',str(f)])
        time.sleep(10)
    raise RuntimeError('Incomplete JOB download')
def connect(w):
    import pymysql
    return pymysql.connect(unix_socket='/var/run/mysqld/mysqld.sock',user='root',database='gpt'+w,charset='utf8mb4',autocommit=True,read_timeout=300)
def job_reader(table,stream,width):
    # Most quoted JOB fields rely on backslash escapes. In two unquoted
    # text fields a literal final backslash instead escapes a CSV delimiter.
    # Reparse only malformed single-line records and still check their width.
    if table not in ('person_info','title'):
        return csv.reader(stream,escapechar='\\')
    def corrected():
        for line in stream:
            if '\\,' in line:
                parsed=next(csv.reader([line],escapechar='\\'))
                if len(parsed)<width:
                    literal=next(csv.reader([line]))
                    if len(literal)==width and literal[0].isdigit():
                        line=line.replace('\\','\\\\')
            yield line
    return csv.reader(corrected(),escapechar='\\')

def import_job():
    if (D/'job.ready').exists():return
    if not (D/'archive.ready').exists():
        if (D/'archive.pid').exists():
            pid=int((D/'archive.pid').read_text())
            while Path(f'/proc/{pid}').exists() and not (D/'archive.ready').exists():
                if 'Z' in Path(f'/proc/{pid}/stat').read_text().split()[2]:break
                time.sleep(20)
        if not (D/'archive.ready').exists():download()
    schema=(JOB/'schema.sql').read_text()
    tables=re.findall(r'CREATE TABLE (\w+)',schema)
    assert len(tables)==21
    if not (D/'job.created').exists():
        sql('CREATE DATABASE gptjob CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')
        (D/'job.created').touch()
    with connect('job') as db,db.cursor() as c:
        for s in schema.split(';'):
            if s.strip():
                assert s.strip().startswith('CREATE TABLE ')
                c.execute(s.replace('CREATE TABLE ','CREATE TABLE IF NOT EXISTS ').replace(' text',' longtext'))
        csv.field_size_limit(10**8)
        with tarfile.open(D/'imdb.tgz','r:gz') as tar:
            for member in tar:
                t=member.name.removesuffix('.csv')
                if t not in tables:continue
                c.execute(f'SELECT COUNT(*) FROM {t}')
                n=c.fetchone()[0]
                print('JOB',t,'loaded rows',n,flush=True)
                c.execute('DESCRIBE '+t)
                width=len(c.fetchall())
                stream=io.TextIOWrapper(tar.extractfile(member),encoding='utf-8',errors='replace',newline='')
                reader=job_reader(t,stream,width)
                chunk=[]
                def flush():
                    if not chunk:return
                    import tempfile
                    with tempfile.NamedTemporaryFile(mode='w',dir='/var/lib/mysql-files') as f:
                        f.writelines(chunk)
                        f.flush()
                        os.fchmod(f.fileno(),0o644)
                        c.execute(f"LOAD DATA INFILE '{f.name}' INTO TABLE {t} CHARACTER SET utf8mb4")
                        assert c.rowcount==len(chunk)
                    chunk.clear()
                count=0
                for count,row in enumerate(reader,1):
                    if count<=n:continue
                    if len(row)!=width:raise ValueError((t,count,len(row),width))
                    chunk.append('\t'.join(x.replace('\\','\\\\').replace('\t','\\t').replace('\n','\\n').replace('\r','\\r') if x else '\\N' for x in row)+'\n')
                    if len(chunk)>=50000:flush()
                flush()
                c.execute(f'SELECT COUNT(*) FROM {t}')
                assert c.fetchone()[0]==count>0
        for s in (JOB/'fkindexes.sql').read_text().split(';'):
            if s.strip():
                assert re.fullmatch(r'create index \w+ on \w+\(\w+\)',s.strip(),re.I)
                try:c.execute(s)
                except Exception as e:
                    if e.args[0]!=1061:raise
        for t in tables:
            c.execute('ANALYZE TABLE '+t)
            c.execute(f'SELECT 1 FROM {t} LIMIT 1')
            assert c.fetchone()
    (D/'job.ready').touch()
def queries(w):
    if w=='job':
        files=sorted(JOB.glob('[0-9]*[a-z].sql'))
        assert len(files)==113
    else:files=[SRC/f'sql/tpch/Q{i}.sql' for i in range(1,23)]
    out={}
    for f in files:
        s=f.read_text().strip().rstrip(';')
        if w=='job':s=s.replace('AS character,','AS `character`,')
        if f.name=='Q15.sql':
            view,q,_=s.split(';')
            s='WITH revenue0 (supplier_no,total_revenue) AS ('+view.split(' as',1)[1]+') '+q
        assert re.match('select|with',s,re.I) and ';' not in s
        out[f.stem]=s
    return out
def explain(w,ids=None):
    plans=[]
    with connect(w) as db, db.cursor() as c:
        for k,q in queries(w).items():
            if ids and k not in ids:continue
            c.execute('EXPLAIN '+q)
            plans.append([[r[1],r[4],r[9],r[10],r[11]] for r in c.fetchall()])
    return plans
def run(w,duration):
    qs=list(queries(w).items())
    random.Random(1).shuffle(qs)
    bar=threading.Barrier(11,timeout=30)
    lat=[]
    names=[]
    ids=[]
    def worker(i):
        with connect(w) as db, db.cursor() as c:
            c.execute('SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ')
            c.execute('SET SESSION TRANSACTION READ ONLY')
            ids.append(db.thread_id())
            bar.wait()
            j=i*len(qs)//10
            while time.monotonic()<stop:
                name,q=qs[j%len(qs)]
                t=time.monotonic()
                try:c.execute(q);c.fetchall()
                except Exception as e:
                    if e.args[0]==1317 and time.monotonic()>=stop:return
                    raise
                end=time.monotonic()
                if end<=stop:
                    lat.append((end-t)*1000)
                    names.append((end-t,name))
                j+=1
    with connect(w) as admin,admin.cursor() as ctl,concurrent.futures.ThreadPoolExecutor(10) as pool:
        tasks=[pool.submit(worker,i) for i in range(10)]
        while bar.n_waiting<10:
            for f in tasks:
                if f.done():f.result()
            time.sleep(.01)
        stop=time.monotonic()+duration
        bar.wait()
        time.sleep(max(0,stop-time.monotonic()))
        for tid in ids:
            try:ctl.execute(f'KILL QUERY {int(tid)}')
            except Exception as e:
                if e.args[0]!=1094:raise
        for f in tasks:f.result()
    lat.sort()
    p=lambda x:lat[math.ceil(x*len(lat))-1] if lat else None
    return dict(mean_ms=statistics.mean(lat) if lat else None,throughput=len(lat)/duration,p95_ms=p(.95),p99_ms=p(.99),completed=len(lat),coverage=len(set(n for _,n in names)),slow=list(dict.fromkeys(n for _,n in sorted(names,reverse=True)))[:2])
if __name__=='__main__':download()
