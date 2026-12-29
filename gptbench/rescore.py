"""Re-score recorded trials without fabricating missing rechecks."""
import json,csv,sys,os,shutil
from pathlib import Path
def save(p,s):
 t=p.with_name(p.name+'.rescore');t.write_text(s);t.replace(p)
def score(folder,pg,apply=False):
 p=Path(folder)
 rows=list(map(json.loads,(p/'history.jsonl').read_text().splitlines()))
 samples={}
 if pg:
  for x in map(json.loads,(p/'samples.jsonl').read_text().splitlines()):
   samples[x['round'],x['repeat']]=x
 with (p/'rounds.csv').open() as f: old=list(csv.DictReader(f))
 assert len(rows)==len(old)
 best=None;pending=[]
 for i,(r,line) in enumerate(zip(rows,old)):
  assert i==r['round']==int(line['round'])
  if r['valid']:
   obs=[samples[i,k+1] for k in range(len(r['samples']))] if pg else r['samples']
   rates=[s['rate'] for s in obs]
   assert rates==json.loads(line['raw_rates'])
   assert len(rates) in ((3,) if not i else (1,4))
   x=(min if i else max)(obs,key=lambda x:x['rate'])
   if not i:base=x['rate']
   policy='max3' if not i else 'min4' if len(obs)==4 else 'single'
   if not i or len(obs)==4 and x['rate']>best['rate']:best=r
   if len(obs)==1 and x['rate']>best['rate']:
    pending.append(i);policy='single_unconfirmed'
   r.update(rate=x['rate'],policy=policy,selected_repeat=obs.index(x)+1,round_gain_pct=100*(x['rate']/base-1))
   if pg:
    r.update(success_pct=x['success_pct'])
    line.update(rate=r['rate'],selected_repeat=r['selected_repeat'],success_pct=r['success_pct'])
   else:
    r.update(cost=-r['rate'],p95_ms=x['p95_ms'])
    line.update(TPS_or_QPS=r['rate'],p95_ms=x['p95_ms'],selected_repeat=r['selected_repeat'])
    if 'metric' in x:r['metric']=x['metric']
    elif old[i].get('policy') is None:r['metric_source']='original round observation; per-repeat metrics unavailable'
   line.update(round_gain_pct=r['round_gain_pct'],policy=policy)
  r.update(best=best['rate'],gain_pct=100*(best['rate']/base-1))
  line['best_rate' if pg else 'best_primary']=best['rate']
  line['best_gain_pct']=r['gain_pct']
 report=dict(rounds=len(rows)-1,baseline_max=base,confirmed_best_round=best['round'],confirmed_best=best['rate'],gain_pct=rows[-1]['gain_pct'],unconfirmed=pending)
 print(p,report,flush=True)
 if not apply:return
 backup=p/'before_min4'
 backup.mkdir(exist_ok=True)
 for name in ('history.jsonl','rounds.csv','validated.json'):
  if (p/name).exists() and not (backup/name).exists():shutil.copy2(p/name,backup/name)
 if pg and (p/'validated.json').exists():
  val=json.loads((p/'validated.json').read_text())
  assert val['winner']['config']==best['config']
  val.update(best=best,scoring='min4; single unconfirmed excluded')
  save(p/'validated.json',json.dumps(val,indent=2))
 import io
 out=io.StringIO()
 writer=csv.DictWriter(out,fieldnames=list(old[0]))
 writer.writeheader();writer.writerows(old)
 save(p/'rounds.csv',out.getvalue())
 save(p/'history.jsonl',''.join(json.dumps(r)+'\n' for r in rows))
 save(p/'min4_at_transition.json',json.dumps(report,indent=2))
if __name__=='__main__':score(sys.argv[1],sys.argv[2]=='pg','--apply' in sys.argv)

