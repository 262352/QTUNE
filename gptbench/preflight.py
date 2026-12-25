"""Shared MySQL dataset checks. Run before timing and before deploying candidates."""
import re
import time
from pathlib import Path
import pymysql
from core import save, STATE

SCHEMA = dict(tpcc='g38tpcc', twitter='g38twitter', smallbank='g38smallbank',
              ycsb='gptycsb', tpch='gpttpch', job='gptjob')
# Exact counts only for fixed-size tables at this experiment's scale.
SCALE = {
    'twitter': dict(tweets=200000, user_profiles=5000, follows=None, followers=None, added_tweets=None),
    'smallbank': dict(accounts=1000000, checking=1000000, savings=1000000),
    'ycsb': dict(usertable=1000000),
    'tpch': dict(customer=150000, orders=1500000, supplier=10000, region=5, nation=25,
                 part=200000, partsupp=800000, lineitem=None),
    'tpcc': dict(warehouse=20, district=200, item=100000, customer=None, new_order=None,
                 history=None, oorder=None, order_line=None, stock=None),
}
# Only selective point lookups have an access-path requirement. No forced indexes.
PROBES = {
    'twitter': [('select * from tweets where uid=42 limit 10','idx_tweets_uid')],
    'smallbank': [("select * from accounts where name='00000000000000000042'",'idx_accounts_name'),
                  ('select * from checking where custid=42','PRIMARY'),
                  ('select * from savings where custid=42','PRIMARY')],
    'ycsb': [('select * from usertable where ycsb_key=42','PRIMARY')],
    'tpcc': [('select * from item where i_id=42','PRIMARY')],
    'tpch': [('select * from orders where o_orderkey=1','PRIMARY')],
    'job': [('select * from title where id=1','PRIMARY')],
}
class DatasetError(RuntimeError):
    pass

def scale(w):
    if w!='job':
        return SCALE[w]
    schema=(STATE/'gpt100/join-order-benchmark-master/schema.sql').read_text()
    names=re.findall(r'CREATE TABLE (\w+)',schema)
    if len(set(names))!=21:
        raise DatasetError('unexpected JOB schema')
    return dict.fromkeys(names)

def validate_stats(expected, estimates):
    missing=[t for t in expected if t!='added_tweets' and estimates.get(t,0)<=0]
    if missing:
        raise DatasetError('missing or zero persistent row estimates: '+','.join(missing))

def validate_plan(row,index):
    if not row or row[4] not in ('const','eq_ref','ref','range') or row[6]!=index:
        raise DatasetError('unexpected baseline lookup plan for '+index+': '+str(row))
    return dict(table=row[2],access=row[4],index=row[6],estimated_rows=row[9])

def inspect(c,w,db,refresh):
    expected=scale(w)
    c.execute('SELECT @@innodb_stats_persistent')
    if not c.fetchone()[0]:
        raise DatasetError('persistent optimizer statistics disabled')
    c.execute('SHOW TABLES')
    tables={r[0] for r in c.fetchall()}
    if tables!=set(expected):
        raise DatasetError('table set mismatch: '+str(tables.symmetric_difference(expected)))
    counts={}
    if refresh:
        for t,n in expected.items():
            c.execute('ANALYZE TABLE `'+t+'`')
            result=c.fetchall()
            if not result or result[-1][2:]!=('status','OK') or any(r[2]=='error' for r in result):
                raise DatasetError('ANALYZE failed: '+str(result))
            if n is not None or w=='twitter':
                c.execute('SELECT COUNT(*) FROM `'+t+'`')
                counts[t]=c.fetchone()[0]
                if n is not None and counts[t]!=n:
                    raise DatasetError(f'{db}.{t}: expected {n}, got {counts[t]}')
            else:
                c.execute('SELECT 1 FROM `'+t+'` LIMIT 1')
                if not c.fetchone():raise DatasetError('empty table '+t)
    c.execute('SELECT table_name,n_rows FROM mysql.innodb_table_stats WHERE database_name=%s',(db,))
    estimates=dict(c.fetchall())
    validate_stats(expected,estimates)
    plans=[]
    for stmt,key in PROBES[w]:
        c.execute('EXPLAIN '+stmt)
        plans.append(validate_plan(c.fetchone(),key))
    return dict(schema=db,counts=counts,estimates=estimates,probes=plans,utc=time.time())

def check(w,folder,refresh=False,schema=None):
    db=schema or SCHEMA[w]
    try:
        with pymysql.connect(user='root',unix_socket='/var/run/mysqld/mysqld.sock',
                             database=db,autocommit=True,read_timeout=600) as conn, conn.cursor() as c:
            report=inspect(c,w,db,refresh)
        if refresh:
            save(Path(folder)/'dataset.json',report)
        return report
    except Exception as exc:
        raise DatasetError(f'{w} dataset check failed: {exc}') from exc
