from probe import templates,bind,physical,SWITCHES
from adaptive import pymysql
import csv,json,sys,fcntl
from core import STATE
from pathlib import Path
lock=open(STATE/'online.lock','a')
fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
d=Path(sys.argv[1])
rows=[]
for db,rr in templates().items():
 with pymysql.connect(unix_socket='/var/run/mysqld/mysqld.sock',user='root',db='qttwitter' if db=='twitter' else db,autocommit=True) as con,con.cursor() as c:
  c.execute("SET @orig=@@session.optimizer_switch")
  for j,r in enumerate(rr,1):
   if not r['sql'].startswith('select'):continue
   for i in [1,7,31]:
    q=bind(r['sql'],i)
    assert ';' not in q and '?' not in q
    def plan():
     c.execute('EXPLAIN FORMAT=JSON '+q)
     return physical(json.loads(c.fetchone()[0]))
    p=plan()
    for switch in SWITCHES+['eq_range_index_dive_limit=1','optimizer_search_depth=1','optimizer_prune_level=0','sort_buffer_size=2097152']:
     if switch in SWITCHES:c.execute("SET SESSION optimizer_switch='"+switch+"'")
     else:c.execute('SET SESSION '+switch)
     a=plan()
     rows.append([db,('T' if db=='tpcc' else 'W')+f'{j:02}',i,switch,int(a!=p)])
     if switch in SWITCHES:c.execute('SET SESSION optimizer_switch=@orig')
     else:c.execute('SET SESSION '+switch.split('=')[0]+'=DEFAULT')
with open(d/'explain.csv','w') as f:
 w=csv.writer(f);w.writerow(['db','qid','binding','setting','physical_changed']);w.writerows(rows)
print(len(rows),[r for r in rows if r[-1]][:15])
