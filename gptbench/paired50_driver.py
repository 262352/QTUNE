"""Matched 50-round evaluation on host4: YCSB, Twitter and CH-benCHmark.

Run from /root/OB/Qtune with the gptbench environment and PYTHONPATH set as in
gptbench/paired_start.sh. This intentionally builds on paired60's two optimizer
implementations, but uses a new state directory, a new limit (50), a 15s/90s
window and a 128MB/100MB native-default MySQL baseline.
"""
from __future__ import annotations
import csv, fcntl, json, math, os, re, shutil, signal, subprocess, sys, tempfile, time, traceback
import xml.etree.ElementTree as ET
from pathlib import Path

import pymysql, argparse, uuid, hashlib
from core import STATE, save, sql
import paired_queue as q
import paired_metrics as m
import official as g
import queue50 as a
import upstream as u
import signals, preflight, search

# ---------------------------------------------------------------- constants
N = 50
P = STATE / 'paired50'
CLIENTS = {'ycsb': 16, 'twitter': 16, 'chbenchmark': 16}
SCHEMAS = {
    'ycsb': 'paired50ycsb',
    'twitter': 'paired50twitter',
    'chbenchmark': 'paired50ch',
}
SEEDS = {
    'ycsb': ('paired60seed', ['usertable']),
    'twitter': ('paired50twitter_seed',
                 ['added_tweets', 'followers', 'follows', 'tweets', 'user_profiles']),
    'chbenchmark': ('chtest', ['customer', 'district', 'history', 'item', 'nation',
                                'new_order', 'oorder', 'order_line', 'region',
                                'stock', 'supplier', 'warehouse']),
}
WORKLOADS = ['twitter', 'ycsb', 'chbenchmark']
BENCHBASE = Path('/opt/dtune/benchbase')
JAR = BENCHBASE / 'benchbase.jar'
REF = json.loads((Path('/root/OB/DTune/runs/20261211_044308_deepseek/baseline_preflight.json')).read_text())
for _d in (REF.get('required_values', {}), REF.get('hardware_baseline', {})):
    _d['innodb_buffer_pool_size'] = '134217728'
    _d['innodb_redo_log_capacity'] = '104857600'
DEFAULTS = dict(innodb_buffer_pool_size='134217728',innodb_redo_log_capacity='104857600',
    innodb_buffer_pool_instances='1',innodb_io_capacity='200',innodb_io_capacity_max='2000',
    innodb_flush_log_at_trx_commit='1',sync_binlog='1',max_connections='151',
    innodb_thread_concurrency='0',innodb_concurrency_tickets='5000',innodb_spin_wait_delay='6',
    innodb_sync_spin_loops='30',transaction_isolation='REPEATABLE-READ',
    innodb_buffer_pool_load_at_startup='OFF',innodb_buffer_pool_dump_at_shutdown='OFF')
REF['required_values'].update(DEFAULTS)
g.REF = REF
EXPECTED = dict(twitter=dict(tweets=200000,user_profiles=5000,followers=11502,follows=11502,added_tweets=0),
    ycsb=dict(usertable=100000),chbenchmark=dict(warehouse=1,stock=100000,order_line=300040,customer=30000,oorder=30000))

def check_rows(w,db):
    with mysql_conn(db) as conn, conn.cursor() as cur:
        for table,expected in EXPECTED[w].items():
            cur.execute('SELECT COUNT(*) FROM `%s`'%table)
            actual=cur.fetchone()[0]
            if actual!=expected:
                raise RuntimeError(f'{db}.{table}: {actual} rows, expected {expected}')

m.ROOT = P
m.SCHEMA = SCHEMAS
m.CLIENTS = CLIENTS
q.P = P
q.N = N
q.CONSERVATIVE_SCORING = True
g.D = P
q.SCHEMA = SCHEMAS
q.CLIENTS = CLIENTS
preflight.SCHEMA.update(SCHEMAS)
signals.SCHEMA.update(SCHEMAS)

# ---------------------------------------------------------------- state/data
def mysql_conn(db=None):
    return pymysql.connect(user='root', unix_socket='/var/run/mysqld/mysqld.sock',
                           database=db, autocommit=True, charset='utf8mb4',
                           read_timeout=7200, write_timeout=7200)

def reset_workload(w):
    """Restore the workload to its own seed before every measurement."""
    seed, tables = SEEDS[w]
    working = SCHEMAS[w]
    with mysql_conn() as c, c.cursor() as cur:
        cur.execute('SET FOREIGN_KEY_CHECKS=0')
        for t in tables:
            cur.execute('TRUNCATE TABLE `%s`.`%s`' % (working, t))
            cur.execute('INSERT INTO `%s`.`%s` SELECT * FROM `%s`.`%s`' %
                        (working, t, seed, t))
        cur.execute('SET FOREIGN_KEY_CHECKS=1')
        for t in tables:
            cur.execute('ANALYZE TABLE `%s`.`%s`' % (working, t))
        cur.fetchall()

def _set(node, name, value, attrs=None):
    if attrs is None:
        child = node.find(name)
    else:
        child = next((x for x in node.findall(name) if x.attrib == attrs), None)
    if child is None:
        child = ET.SubElement(node, name, attrs or {})
    child.text = str(value)
    return child

def make_xmls():
    P.mkdir(parents=True, exist_ok=True)
    # YCSB: 100k rows and MySQL's native isolation.
    doc = ET.parse(STATE / 'paired60/ycsb.xml')
    root = doc.getroot()
    _set(root, 'url', f'jdbc:mysql://127.0.0.1:3306/{SCHEMAS["ycsb"]}?rewriteBatchedStatements=true&allowPublicKeyRetrieval=true&sslMode=DISABLED')
    _set(root, 'isolation', 'TRANSACTION_REPEATABLE_READ')
    _set(root, 'scalefactor', '100')
    _set(root, 'terminals', '16')
    if root.find('randomSeed') is None:
        ET.SubElement(root, 'randomSeed').text = '0'
    for work in root.findall('works/work'):
        _set(work, 'time', '90'); _set(work, 'warmup', '15'); _set(work, 'rate', 'unlimited')
    _set(root.find('works/work'), 'weights', '50,5,15,10,10,10')
    doc.write(P / 'ycsb.xml', encoding='unicode', xml_declaration=True)

    # Twitter: same trace-based workload as the host4 Twitter setup.
    doc = ET.parse(STATE / 'twitter.private.xml')
    root = doc.getroot()
    _set(root, 'url', f'jdbc:mysql://127.0.0.1:3306/{SCHEMAS["twitter"]}?rewriteBatchedStatements=true&allowPublicKeyRetrieval=true&sslMode=DISABLED')
    _set(root, 'isolation', 'TRANSACTION_REPEATABLE_READ')
    _set(root, 'terminals', '16')
    for work in root.findall('works/work'):
        _set(work, 'time', '90'); _set(work, 'warmup', '15'); _set(work, 'rate', 'unlimited')
    doc.write(P / 'twitter.xml', encoding='unicode', xml_declaration=True)

    # CH-benCHmark: host5's mixed TPCC/TPC-H structure on MySQL.
    doc = ET.parse('/opt/dtune/benchbase/config/mysql/sample_chbenchmark_config.xml')
    root = doc.getroot()
    # Copy credentials from the local TPCC configuration.
    ref = ET.parse('/opt/dtune/tpcc.local.xml').getroot()
    for key in ('username', 'password'):
        _set(root, key, ref.findtext(key))
    _set(root, 'url', f'jdbc:mysql://127.0.0.1:3306/{SCHEMAS["chbenchmark"]}?rewriteBatchedStatements=true&allowPublicKeyRetrieval=true&sslMode=DISABLED')
    _set(root, 'isolation', 'TRANSACTION_REPEATABLE_READ')
    _set(root, 'scalefactor', '1')
    _set(root, 'terminals', '16')
    _set(root, 'terminals', '12', {'bench': 'tpcc'})
    _set(root, 'terminals', '4', {'bench': 'chbenchmark'})
    if root.find('randomSeed') is None:
        ET.SubElement(root, 'randomSeed').text = '0'
    if root.find('loaderThreads') is None:
        ET.SubElement(root, 'loaderThreads').text = '4'
    for work in root.findall('works/work'):
        _set(work, 'time', '90'); _set(work, 'warmup', '15'); _set(work, 'rate', 'unlimited')
        _set(work, 'weights', '45,43,4,4,4', {'bench': 'tpcc'})
        _set(work, 'weights', '3, 2, 3, 2, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5', {'bench': 'chbenchmark'})
    doc.write(P / 'chbenchmark.xml', encoding='unicode', xml_declaration=True)

def run_bench(w):
    if w == 'ycsb':
        return m.ycsb(P, CLIENTS[w], 90)
    cfg = P / (w + '.xml')
    bench_name = 'tpcc,chbenchmark' if w == 'chbenchmark' else w
    tmp = tempfile.mkdtemp(prefix='bb-', dir=P)
    log = P / ('bench-%s.log' % w)
    launcher = ['-cp', str(P/'chclasses')+':'+str(JAR), 'com.oltpbenchmark.DBWorkload'] if w=='chbenchmark' else ['-jar',str(JAR)]
    cmd = ['java', '-Xmx2g', *launcher, '-b', bench_name, '-c', str(cfg),
           '--create=false', '--load=false', '--execute=true', '-d', tmp]
    with log.open('w') as f:
        subprocess.run(cmd, cwd=BENCHBASE, stdout=f, stderr=subprocess.STDOUT, check=True, timeout=400)
    summary = list(Path(tmp).glob('*.summary.json'))
    if len(summary) != 1:
        raise RuntimeError('expected one summary, got %d' % len(summary))
    s = json.loads(summary[0].read_text())
    if s.get('Final State') != 'EXIT':
        raise ValueError('benchmark did not exit cleanly')
    text=re.sub(r'\x1b\[[0-9;]*m','',log.read_text(errors='replace'))
    if re.search(r'Unexpected SQL Errors:\s*(?!<EMPTY>)\S+\s+\[',text):
        raise RuntimeError('Unexpected SQL errors: inspect '+str(log))
    elapsed = float(s['Elapsed Time (nanoseconds)']) / 1e9
    if not 87 <= elapsed <= 95:
        raise ValueError('bad timed window %.2f' % elapsed)
    shutil.rmtree(tmp)  # unique BenchBase scratch directory after verified summary
    p = s['Latency Distribution']
    p95 = float(p['95th Percentile Latency (microseconds)']) / 1000
    if w == 'twitter':
        # This BenchBase build reports Throughput/Measured Requests, not the
        # older PostgreSQL build's Measured Goodput key.
        rate = float(s.get('Throughput (requests/second)',
                           float(s['Measured Requests']) * 1e9 / float(s['Elapsed Time (nanoseconds)'])))
        return dict(rate=rate, throughput=rate, completed=float(s.get('Measured Successful Requests', s.get('Measured Requests', 0))),
                    p95_ms=p95, mean_ms=float(p['Average Latency (microseconds)'])/1000,
                    elapsed=elapsed, source='twitter:measured_requests')

    # This MySQL/BenchBase build emits only aggregate Throughput/Goodput in
    # the summary JSON (no Measured Type Statistics). Use the measured aggregate
    # completion rate as the scalar objective and retain overall p95.
    rate = float(s.get('Throughput (requests/second)',
                       float(s['Measured Requests']) * 1e9 / float(s['Elapsed Time (nanoseconds)'])))
    if rate <= 0:
        raise ValueError('no CH-benchmark throughput')
    return dict(rate=rate, throughput=rate, completed=float(s.get('Measured Requests', 0)),
                p95_ms=p95, mean_ms=float(p['Average Latency (microseconds)'])/1000,
                elapsed=elapsed, chbenchmark_requests=float(s.get('Measured Requests', 0)),
                source='chbenchmark:measured_requests_per_second')

# ---------------------------------------------------------------- patched trial
q.reset_ycsb = lambda: None
def trial(w, method, n, c, repeat):
    q.log(workload=w, method=method, round=n, repeat=repeat, state='restart')
    # Always reload at defaults, then cold restart; never measure the insert-warmed pool.
    a.deploy({},True)
    reset_workload(w)
    check_rows(w,SCHEMAS[w])
    v = q.activate(w,c)
    if not c:
        g.verify(v,True)
        save(P/method/w/'default_readback.json',{k:v[k] for k in DEFAULTS})
    if v['innodb_buffer_pool_dump_at_shutdown']!='OFF':
        raise RuntimeError('buffer pool dump enabled')
    q.log(workload=w, method=method, round=n, repeat=repeat, state='benchmark')
    result = run_bench(w)
    result.update(cost=q.objective(w, result), metric=q.metrics(),
                  actual={k: v[k] for k in (c or DEFAULTS)})
    assert result['rate'] > 0 and result['p95_ms'] > 0
    return result
q.trial = trial

# ---------------------------------------------------------------- lifecycle
def main():
    os.umask(0o077)
    parser=argparse.ArgumentParser()
    mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--fresh',action='store_true')
    mode.add_argument('--resume',action='store_true')
    args=parser.parse_args()
    guard=(STATE/'paired50.lock').open('a')
    lock=(STATE/'online.lock').open('a')
    for fd in (guard,lock):
        fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
    for p in Path('/proc').glob('[0-9]*/cmdline'):
        if int(p.parent.name)==os.getpid(): continue
        try: argv=p.read_bytes().split(b'\0')
        except (OSError,PermissionError):continue
        if any(x.split(b'/')[-1] in (b'paired50_driver.py',b'benchbase.jar') for x in argv):
            raise RuntimeError('active driver or benchmark: '+p.parent.name)
    u.verify_source()
    u.client()
    override=g.OLD.with_name('zz-zz-paired50.cnf')
    marker=STATE/'paired50-owner.json'
    def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
    def restore():
        info=json.loads(marker.read_text())
        if a.HELD.exists():
            if g.OLD.exists() or digest(a.HELD)!=info['sha256']:raise RuntimeError('ambiguous held config')
            override.unlink(missing_ok=True)
            a.PATCH.unlink(missing_ok=True)
            a.HELD.rename(g.OLD)
        if digest(g.OLD)!=info['sha256']:raise RuntimeError('original config changed')
        g.D=STATE
        g.restart()
        marker.unlink()
    if marker.exists():restore()
    if not g.OLD.is_file() or any(f.exists() for f in (g.HELD,a.PATCH,a.HELD,override)):
        raise RuntimeError('unowned MySQL configuration; refusing to overwrite')
    if int(sql("select count(*) from information_schema.processlist where command!='Daemon' and id!=connection_id()")[0][0]):
        raise RuntimeError('other MySQL clients')
    if args.fresh:
        if P.exists():
            if P.is_symlink():raise RuntimeError('unexpected state link')
            P.rename(STATE/('paired50-previous-'+uuid.uuid4().hex))
        P.mkdir()
        info=dict(run_id=uuid.uuid4().hex,started_at=time.strftime('%FT%TZ',time.gmtime()),state_dir=str(P))
    else:
        info=json.loads((P/'run.json').read_text())
        if info['state_dir']!=str(P):raise RuntimeError('wrong state')
    info.update(driver_pid=os.getpid())
    save(P/'run.json',info)
    sys.stdout=sys.stderr=open(P/'run.log','a',buffering=1)
    print(info)
    g.D=P
    for method in ('gpt','agent'):(P/method).mkdir(exist_ok=True)
    if not (P/'knowledge_collection').exists():
        os.symlink((STATE/'paired60/knowledge_collection').resolve(strict=True),P/'knowledge_collection')
    if not (P/'bounds.json').exists():shutil.copyfile(STATE/'paired60/bounds.json',P/'bounds.json')
    make_xmls()
    for w in WORKLOADS: check_rows(w,SEEDS[w][0])
    subprocess.run(['javac','-cp',str(JAR),'-d',str(P/'chclasses'),str(Path(__file__).with_name('Q15.java'))],check=True)
    save(P/'protocol.json',dict(**info,budget=N,clients=CLIENTS,workloads=WORKLOADS,methods=['gpt','agent'],
        warmup_seconds=15,measure_seconds=90,baseline=DEFAULTS,baseline_score='max3',
        challenger='strict record then min of 3 new repeats',chbenchmark='aggregate requests/s, Q15 local CTE'))
    for sig in (signal.SIGTERM,signal.SIGINT,signal.SIGHUP):
        signal.signal(sig,lambda n,_:sys.exit(128+n))
    try:
        q.log(state='prepare')
        save(marker,dict(sha256=digest(g.OLD),run_id=info['run_id']))
        g.OLD.rename(a.HELD)
        override.write_text('[mysqld]\ninnodb_buffer_pool_load_at_startup=OFF\ninnodb_buffer_pool_dump_at_shutdown=OFF\n')
        override.chmod(0o644)
        v=a.deploy({},True)
        save(P/'startup_defaults.json',{k:v[k] for k in DEFAULTS})
        for w in WORKLOADS:
            for method in ('gpt','agent'):
                q.execute(w,method)
        q.log(state='finished')
    except BaseException as exc:
        q.log(state='error',error=repr(exc)[:200])
        raise
    finally:
        for sig in (signal.SIGTERM,signal.SIGINT,signal.SIGHUP):signal.signal(sig,signal.SIG_IGN)
        if marker.exists():restore()

if __name__=='__main__':
    main()
