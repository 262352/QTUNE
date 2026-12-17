"""Ordered subtree and scale features for pinned MySQL 8 workloads."""
import json, math, os, re, sys
from collections import Counter, defaultdict
from statistics import mean, median
from probe import DIR, templates, twitter_fixture, bind, save
from portfolio import tpch
from core import signature
sys.path.insert(0,str(DIR/"deps"))
import pymysql

def operator(desc):
    s=desc.lower()
    for key in ['nested loop antijoin','nested loop semijoin','nested loop left join','nested loop',
                'hash antijoin','hash semijoin','hash join','index range scan','index lookup',
                'index scan','table scan','group aggregate','aggregate','sort','filter','materialize',
                'limit','rows fetched','hash','stream','temporary table','window','select #']:
        if key in s.split(' (')[0]:
            return key.replace(' ','_')
    return re.split(' on | using |:| [(]',s)[0][:40]

def decode(tree,mode,tables):
    root=dict(op=mode,children=[])
    stack=[(-1,root)]
    for l in tree.splitlines():
        if '-> ' not in l: continue
        depth=l.index('-> ')
        desc=l[depth+3:]
        while len(stack)>1 and stack[-1][0]>=depth: stack.pop()
        m=re.search(r'rows=([\d.eE+-]+)',desc)
        node=dict(op=operator(desc),children=[],rows=float(m[1]) if m else None,detail=desc)
        stack[-1][1]['children'].append(node)
        stack.append((depth,node))
    root['source']='TREE'
    if not root['children'] or root['children'][0]['op']=='rows_fetched':
        root['source']='JSON'
        root['children']=[dict(op='access_'+t.get('access_type','unknown'),children=[],
                          rows=t.get('rows_examined_per_scan')) for t in tables]
    return root

def wl(n):
    c=Counter()
    def visit(n):
        subs=[visit(k) for k in n['children']]
        labels=[n['op']]+[n['op']+'('+','.join(s[i] for s in subs)+')' for i in range(2)]
        c.update(str(i)+':'+v for i,v in enumerate(labels))
        return labels
    visit(n)
    return c

def distance(a,b):
    x,y=a['wl'],b['wl']
    norm=math.sqrt(sum(v*v for v in x.values())*sum(v*v for v in y.values()))
    d=max(0,1-sum(v*y.get(k,0) for k,v in x.items())/norm)
    u,v=a['scaled'],b['scaled']
    keys=u.keys()&v.keys()
    return (d+mean(abs(u[k]-v[k]) for k in keys))/2 if keys else d

def cluster(rows):
    ids=sorted(rows)
    for r in rows.values(): r['scaled']={}
    for k in sorted(set().union(*(r['stat'] for r in rows.values()))):
        vals={i:math.log1p(rows[i]['stat'][k]) for i in ids if k in rows[i]['stat']}
        lo,hi=min(vals.values()),max(vals.values())
        if hi>lo:
            for i,v in vals.items():rows[i]['scaled'][k]=(v-lo)/(hi-lo)
    d={i:{j:distance(rows[i],rows[j]) for j in ids} for i in ids}
    def avg(i,b):return mean(d[i][j] for j in b)
    def score(i,a):
        if len(a)==1:return 0.
        x=avg(i,[j for j in a if j!=i])
        y=min(avg(i,b) for b in groups if b!=a)
        return (y-x)/(max(x,y) or 1)
    groups=[[i] for i in ids]
    best=[ids]; top=0; scores={}
    while len(groups)>2:
        _,a,b=min((mean(avg(i,b) for i in a),a,b) for j,a in enumerate(groups) for b in groups[j+1:])
        groups.remove(a);groups.remove(b);groups.append(sorted(a+b))
        s=mean(score(i,a) for a in groups for i in a)
        scores[len(groups)]=round(s,5)
        if s>0 and s>=top-1e-9:best=groups.copy(); top=s
    return dict(groups=sorted(best),scores=scores)

def tables(p):
    if isinstance(p,dict):
        if 'table_name' in p:yield p
        for v in p.values():yield from tables(v)
    if isinstance(p,list):
        for v in p:yield from tables(v)

def query(c,q):
    c.execute(q)
    return c.fetchall()

def schema(c):
    meta={}
    for name,n,w,size,idx in query(c,'select table_name,table_rows,avg_row_length,data_length,index_length from information_schema.tables where table_schema=database()'):
        meta[name]=dict(rows=n,width=w,size=size,index_size=idx,cols={})
    for t,k,typ,w in query(c,'select table_name,column_name,data_type,character_maximum_length from information_schema.columns where table_schema=database()'):
        meta[t]['cols'][k]=dict(type=typ,max_chars=w)
    for t,k,ix,pos,card in query(c,'select table_name,column_name,index_name,seq_in_index,cardinality from information_schema.statistics where table_schema=database()'):
        if k and pos==1:meta[t]['cols'][k].update(index=ix,ndv=card)
    return meta

def encode(c,q,meta):
    p=json.loads(query(c,'EXPLAIN FORMAT=JSON '+q)[0][0])
    tree=query(c,'EXPLAIN FORMAT=TREE '+q)[0][0]
    mode='locking_read' if 'for update' in q.lower() else q.split()[0].lower()
    ts=list(tables(p))
    root=decode(tree,mode,ts)
    f=defaultdict(list); accesses=[]
    def add(key,v):
        if v is not None:f[key].append(float(v))
    def walk(n):
        for ch in n['children']:walk(ch)
        if n['children']:add(n['op']+'_input',n['children'][0].get('rows'))
        add(n['op']+'_output',n.get('rows'))
    walk(root)
    for t in ts:
        name=t['table_name']
        m=meta.get(name,{})
        n=t.get('rows_examined_per_scan')
        cols=t.get('used_columns',[])
        if not cols:cols=[k for k in m.get('cols',{}) if re.search(r'\b'+re.escape(k)+r'\b',q,re.I)]
        for k in cols:
            col=m.get('cols',{}).get(k,{})
            add('ndv',col.get('ndv'));add('char_width',col.get('max_chars'))
        for k in ('rows','width','size','index_size'):add(k,m.get(k))
        add('access_rows',n);add('column_count',len(cols));add('filtered',t.get('filtered'))
        if n is not None and m.get('rows'):add('ratio',n/m['rows'])
        if n is not None and m.get('width'):add('scan_bytes',n*m['width'])
        accesses.append(dict(table=name,columns=cols,index=t.get('key'),keys=t.get('used_key_parts',[]),
                             method=t.get('access_type'),mode=mode,rows=n))
    return dict(tree=root,wl=wl(root),access=accesses,stat={k:max(v) for k,v in f.items()})

def run():
    sets=templates()
    fixture,h,counts=tpch()
    result={}
    with pymysql.connect(unix_socket=os.getenv('QTUNE_SOCKET','/var/run/mysqld/mysqld.sock'),
            user=os.getenv('QTUNE_USER','root'),db='tpcc',autocommit=True,read_default_file=os.getenv('QTUNE_MY_CNF')) as conn,conn.cursor() as c:
        meta=schema(c)
        for s in twitter_fixture()+fixture: c.execute(s)
        counts.update({'tweets':20000,'user_profiles':500,'followers':10000,'follows':10000,'added_tweets':0})
        for s in twitter_fixture()[:5]+[s for s in fixture if s.startswith('CREATE TEMPORARY TABLE')]:
            name=s.split()[3]
            base=re.sub(r'\d+$','',name.removeprefix('qt_h_'))
            meta[name]=dict(rows=counts.get(base),cols={k:dict(type=t) for k,t,*_ in query(c,'show columns from '+name)})
        for letter,name in [('T','tpcc'),('W','twitter'),('H','tpch')]:
            rows={}
            qs=list(h.values()) if letter=='H' else [r['sql'] for r in sets[name]]
            for j,q in enumerate(qs,1):
                bindings=[q] if letter=='H' else list(dict.fromkeys(bind(q,i) for i in (1,7,31)))
                variants=[encode(c,b,meta) for b in bindings]
                stat={k:median(v['stat'][k] for v in variants if k in v['stat']) for k in sorted(set().union(*(v['stat'] for v in variants)))}
                cnt=sum((v['wl'] for v in variants),Counter())
                rows[f'{letter}{j:02}']=dict(signature=list(signature(q)),wl=cnt,stat=stat,variants=variants)
            result[name]=dict(rows=rows,**cluster(rows))
            print(name,result[name]['groups'],max(result[name]['scores'].values()))
    save(DIR/'adaptive.json',dict(sets=result,catalog=meta))

if __name__=='__main__':run()
