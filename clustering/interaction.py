"""Sparse access graph from cached EXPLAIN + measured interval. No pairwise joins."""
from collections import Counter,defaultdict
import json,time,statistics,sys
from pathlib import Path

def build(src,ids,groups,stats):
    owner={i:g for g,m in groups.items() for i in m}
    edges={}; tables={}; missing=[]
    for i,q in ids.items():
        row=src['rows'].get(q,{})
        access={}
        for v in row.get('variants',[]):
            for t in v.get('access',[]):
                name=t.get('table')
                if not name:continue
                a=access.setdefault(name,dict(mode=t['mode'],columns=set(),indexes=set()))
                a['columns'].update(t.get('columns') or [])
                if t.get('index'):a['indexes'].add(t['index'])
        if not access:missing.append(i)
        r=stats.get(i,{})
        for name,e in access.items():
            e.update(columns=sorted(e['columns']),indexes=sorted(e['indexes']))
            t=tables.setdefault(name,dict(share=0.,calls=0,modes=Counter(),clusters=Counter(),columns=Counter()))
            n=r.get('calls',0);w=r.get('time_fraction',0.)
            t['calls']+=n;t['share']+=w;t['modes'][e['mode']]+=n;t['clusters'][owner[i]]+=w
            for k in e['columns']:t['columns'][k]+=n
        edges[i]=access
    return dict(edges=edges,tables=tables,missing=missing)

def compact(graph):
    objs=sorted(graph['tables'])
    names={x:'t'+str(n) for n,x in enumerate(objs)}
    cols={x:{c:'c'+str(j) for j,c in enumerate(sorted(graph['tables'][x]['columns']))} for x in objs}
    edges={q:[[names[t],e['mode'],[cols[t][c] for c in e['columns']]] for t,e in a.items()] for q,a in graph['edges'].items()}
    hot={names[t]:[round(x['share'],4),x['calls'],x['modes'],{g:round(w,4) for g,w in x['clusters'].items()},
         [[cols[t][c],n] for c,n in x['columns'].most_common(4)]] for t,x in sorted(graph['tables'].items(),key=lambda a:-a[1]['share'])[:12]}
    return edges,hot

if __name__=='__main__':
    out=Path(sys.argv[1])
    def read(k):return json.loads((out/(k+'.json')).read_text())
    src=read('input');ids=read('groups');stats=read('0-feedback')
    for scale in (1,100):
        key={i+'_'+str(j):v for i,v in ids['ids'].items() for j in range(scale)}
        groups={g:[i+'_'+str(j) for i in m for j in range(scale)] for g,m in ids['groups'].items()}
        st={i:stats[i.split('_')[0]] for i in key}
        times=[]
        for j in range(200 if scale==1 else 10):
            start=time.perf_counter()
            graph=build(src,key,groups,st);e,h=compact(graph)
            times.append((time.perf_counter()-start)*1000)
        print(len(key),len(h),len(graph['missing']),sum(len(a) for a in e.values()),'median_ms',round(statistics.median(times),3),'max_ms',round(max(times),3))
        if scale==1:
            for t,d in sorted(graph['tables'].items(),key=lambda x:-x[1]['share'])[:3]:print(t,d['columns'].most_common(4))
