from probe import templates
from core import signature
import csv,sys,json,statistics as st
from pathlib import Path
from collections import defaultdict
d=Path(sys.argv[1])
def write(name,rows):
 if rows:
  with open(d/name,'w') as f:
   w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
ids={}
for db,rr in templates().items():
 ids[db]={signature(r['sql']):('W' if db=='twitter' else 'T')+f'{j:02}' for j,r in enumerate(rr,1)}
data=defaultdict(list);names={};allrows=[];runs=[]
for line in (d/'samples.jsonl').read_text().splitlines():
 a=json.loads(line);db=a['db'].removeprefix('qt');q={}
 merged={}
 for r in a['rows']:
  k=ids[db].get(signature(r['sql']),r['id'])
  if k not in merged:merged[k]=dict(r)
  else:
   for field in ['calls','ps','examined','tmp_disk','sort_merges','no_index']:merged[k][field]+=r[field]
 for r in merged.values():
  k=ids[db].get(signature(r['sql']),r['id'])
  if k in q:raise ValueError(k)
  names[k]=r['sql']
  q[k]=r['ps']/1e9/r['calls']
  q[k+'n']=r['calls']
  allrows.append(dict(db=db,i=a['i'],knob=a['knob'],qid=k,calls=r['calls'],ms=q[k],examined_per_call=r['examined']/r['calls'],tmp_disk=r['tmp_disk'],sort_merges=r['sort_merges']))
 totals=dict(**a['metrics'],commit_ms=a['commit_ms'],sql_ms_per_commit=sum(r['ps'] for r in a['rows'])/1e9/a['commits'])
 runs.append(dict(db=db,i=a['i'],knob=a['knob'],value=a['value'],**totals,commits=a['commits'],wall_s=a['wall_seconds'],**a['counters']))
 data[db].append(dict(**q,**totals,knob=a['knob'],i=a['i']))
write('runs.csv',runs);write('templates.csv',allrows)
write('queries.csv',[dict(qid=k,sql=v) for k,v in sorted(names.items())])
effects=[]
for db,rr in data.items():
 bs=[r for r in rr if r['knob']=='base']
 if not bs:continue
 print(db,'base',[round(r['tps'],1) for r in bs])
 for k in dict.fromkeys(r['knob'] for r in rr if r['knob']!='base'):
  xs=[r for r in rr if r['knob']==k and r['i']<bs[-1]['i']]
  if not xs:continue
  res={}
  for m in [*totals,*sorted(set(names)&set(bs[0]))]:
   if any(not r.get(m) for r in bs+xs):continue
   b=[r[m] for r in bs];noise=100*st.stdev(b)/st.mean(b)
   diffs=[]
   for x in xs:
    i=x['i'];l=max((r for r in bs if r['i']<i),key=lambda r:r['i']);h=min((r for r in bs if r['i']>i),key=lambda r:r['i'])
    ref=l[m]+(h[m]-l[m])*(i-l['i'])/(h['i']-l['i'])
    diffs.append(100*(x[m]/ref-1))
   low=min(r.get(m+'n',100000) for r in bs+xs)
   ok=len(xs)==2 and min(diffs)*max(diffs)>0 and min(map(abs,diffs))>max(1 if m=='tps' else 3,2*noise) and low>=100
   effects.append(dict(db=db,knob=k,metric=m,base_mean=st.mean(b),base_cv_pct=noise,first_pct=diffs[0],second_pct=diffs[1] if len(xs)>1 else '',avg_pct=st.mean(diffs),min_calls=low if m in names else '',screen=int(ok)))
   res[m]=str(round(st.mean(diffs),2))+('*' if ok else '')
  print(k,len(xs),{m:v for m,v in res.items() if m in totals or m=='W06' or '*' in v})
write('effects.csv',effects)
