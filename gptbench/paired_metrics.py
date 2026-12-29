"""One common evaluation path for both optimizers. No changes to old benchmarks."""
import csv, time, math, random, statistics, json, tempfile, re, threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import pymysql
from core import STATE
from datasets import bb
import analytics
ROOT=STATE/'paired60'
CLIENTS={'ycsb':16,'tpch':1,'job':10}
SCHEMA={'ycsb':'paired60ycsb','tpch':'paired60tpch','job':'gptjob'}
def connect(w):
    return pymysql.connect(user='root',unix_socket='/var/run/mysqld/mysqld.sock',
        database=SCHEMA[w],autocommit=True,read_timeout=650,charset='utf8mb4')
def reset_ycsb():
    with connect('ycsb') as db, db.cursor() as c:
        c.execute('select count(*) from paired60seed.usertable')
        assert c.fetchone()[0]==100000
        c.execute('truncate table paired60ycsb.usertable')
        c.execute('insert into paired60ycsb.usertable select * from paired60seed.usertable order by ycsb_key')
        assert c.rowcount==100000
        c.execute('analyze table paired60ycsb.usertable')
        assert c.fetchall()[-1][-1]=='OK'
def ycsb(root=ROOT,clients=16,seconds=60):
    log=root/'bench.log'
    with tempfile.TemporaryDirectory() as out:
        bb('ycsb',root/'ycsb.xml',out,False,log)
        f,=Path(out).glob('*.summary.json')
        r=json.loads(f.read_text())
        t=re.sub(r'\x1b\[[0-9;]*m','',log.read_text(errors='replace'))
        if not re.search(r'Unexpected SQL Errors:\s*<EMPTY>\s*Unknown Status Transactions:',t):
            raise RuntimeError('BenchBase execution errors')
        p=r['Latency Distribution']
        # This build includes warmup in its success histogram. Only use timed requests
        # when every completion succeeded, including the warmup.
        for label in ('Aborted Transactions','Rejected Transactions (Server Retry)',
                      'Rejected Transactions (Retry Different)','Unexpected SQL Errors','Unknown Status Transactions'):
            if not re.search(re.escape(label)+r':\s*<EMPTY>',t):
                raise RuntimeError('contaminated request counters: '+label)
        rate=r['Measured Requests']*1e9/r['Elapsed Time (nanoseconds)']
        assert math.isclose(rate,r['Throughput (requests/second)'],rel_tol=1e-6)
        assert int(r['terminals'])==clients
        assert rate>0 and seconds-2<=float(r['Elapsed Time (nanoseconds)'])/1e9<=seconds+4
        return dict(rate=rate,completed=r['Measured Requests'],throughput=rate,p95_ms=p['95th Percentile Latency (microseconds)']/1000,
            mean_ms=p['Average Latency (microseconds)']/1000,elapsed=float(r['Elapsed Time (nanoseconds)'])/1e9)
def analytical(w):
    queries=list(analytics.queries(w).items())
    random.Random(0).shuffle(queries)
    count=CLIENTS[w]
    assert len(queries)==(22 if w=='tpch' else 113)
    def execute(i):
        result=[]
        with connect(w) as db,db.cursor() as c:
            c.execute('SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE')
            c.execute('SET SESSION TRANSACTION READ ONLY')
            c.execute('SET SESSION MAX_EXECUTION_TIME=600000')
            start.wait()
            for name,q in queries[i::count]:
                if time.monotonic()>=stop:break
                t=time.monotonic()
                c.execute(q);c.fetchall()
                now=time.monotonic()
                if now<=stop:result.append((name,(now-t)*1000))
        return result
    def batch(seconds):
        nonlocal stop,start
        start=threading.Barrier(count+1,timeout=60)
        with ThreadPoolExecutor(count) as pool:
            workers=[pool.submit(execute,i) for i in range(count)]
            while start.n_waiting<count:
                for f in workers:
                    if f.done():f.result()
                time.sleep(.01)
            begin=time.monotonic()
            stop=begin+seconds
            start.wait()
            vals=[x for f in workers for x in f.result()]
        return vals,time.monotonic()-begin
    start=stop=None
    # Warm up for at least 15 s, finishing any outstanding requests.
    until=time.monotonic()+15
    while time.monotonic()<until:batch(until-time.monotonic())
    if w=='job':
        vals,elapsed=batch(float('inf'))
        assert len(set(k for k,_ in vals))==113 and len(vals)==113
    else:
        vals=[]
        begin=time.monotonic()
        while time.monotonic()-begin<60:
            part,_=batch(60-(time.monotonic()-begin))
            vals.extend(part)
        elapsed=60
        if len(set(k for k,_ in vals))!=22:raise RuntimeError('incomplete TPC-H mix')
    lat=sorted(v for _,v in vals)
    return dict(throughput=len(vals)/elapsed,rate=len(vals)/elapsed,
        p95_ms=lat[math.ceil(.95*len(lat))-1],mean_ms=statistics.mean(lat),
        completed=len(vals),coverage=len(set(k for k,_ in vals)),elapsed=elapsed)
