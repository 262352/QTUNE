"""AgentTune on MySQL 8: use observed digest frequencies in place of offline .wg files."""
import re
from collections import Counter
import psutil, os
from pathlib import Path
from core import sql
from preflight import SCHEMA

def metrics():
    return {k:int(v) for k,v in sql("select name,count from information_schema.innodb_metrics "
                                     "where status='enabled' order by name")}

def profile(w):
    db=SCHEMA[w]
    schema={}
    for t,c in sql(f"select table_name,column_name from information_schema.columns where "
                   f"table_schema='{db}' order by table_name,ordinal_position"):
        schema.setdefault(t.lower(),[]).append(c.lower())
    size=int(sql(f"select sum(data_length+index_length) from information_schema.tables "
                 f"where table_schema='{db}'")[0][0])
    rows=sql(f"select digest_text,count_star from performance_schema.events_statements_summary_by_digest "
             f"where schema_name='{db}' and digest_text is not null and count_star>0")
    if w in ('tpch','job'):
        from analytics import queries
        rows=[(stmt,1) for stmt in queries(w).values()]
    counts=Counter()
    table=Counter()
    cols={t:Counter() for t in schema}
    patterns=dict(read=r'^(select|with)\b',write=r'^(update|insert|delete|replace)\b',
                  group=r'\bgroup\s+by\b',order=r'\border\s+by\b',desc=r'\bdesc\b',
                  aggregation=r'\b(sum|min|max|count|avg)\s*\(',predicates=r'\b(where|and|or)\b')
    for statement,n in rows:
        q=statement.strip().lower().replace(chr(96),'')
        if not any(re.search(patterns[k],q) for k in ('read','write')):continue
        words=Counter(re.findall('[a-z_][a-z0-9_]*',q))
        tables=set(words).intersection(schema)
        if not tables:continue
        n=int(n)
        counts['sql']+=n
        counts['templates']+=1
        for k,regex in patterns.items():counts[k]+=n*len(re.findall(regex,q))
        for op in re.findall(r'>=|<=|<>|!=|=|>|<',q):counts[op]+=n
        for t in tables:
            table[t]+=n
            for i,c in enumerate(schema[t]):
                if c in words:cols[t]['c'+str(i+1)]+=words[c]*n
    if not counts['sql'] or not size:raise RuntimeError('missing workload features '+w)
    def ratio(x,y):
        return round(x/max(1,y),5)
    access={}
    for i,t in enumerate(schema):
        access['t'+str(i+1)]=dict(share=ratio(table[t],sum(table.values())),
            columns={k:ratio(n,sum(cols[t].values())) for k,n in sorted(cols[t].items())})
    features=dict(templates=counts['templates'],sql_count=counts['sql'],
                  per_statement={k:ratio(counts[k],counts['sql']) for k in patterns},
                  comparisons={k:counts[k] for k in ('=','!=','<>','<','>','<=','>=')},
                  tables_per_sql=ratio(sum(table.values()),counts['sql']),access=access)
    cap=Path('/sys/fs/cgroup/memory.max').read_text().strip()
    total=psutil.virtual_memory().total
    if cap!='max':total=min(total,int(cap))
    cpu=len(os.sched_getaffinity(0))
    return dict(workload_features=features,database_kernel='MySQL '+sql('select version()')[0][0],
                database_scale=f'{size/2**20:.1f} MiB data and indexes, {len(schema)} tables',
                hardware=f'{cpu} logical CPUs available, {total/2**30:.1f} GiB shared RAM, '
                         '10 concurrent clients. Respect the supplied resource bounds.')
