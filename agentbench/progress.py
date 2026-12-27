"""Read-only progress summary. Does not query MySQL or DeepSeek."""
import csv, json
from pathlib import Path

root=Path(__file__).resolve().parents[1]/'state/agent50'
def load(name):
    return json.loads((root/name).read_text()) if (root/name).exists() else {}

def diversity(folder):
    history=folder/'history.jsonl'
    beams=folder/'beams.jsonl'
    if not history.exists() or not beams.exists():return {}
    rows=list(map(json.loads,history.read_text().splitlines()))
    nodes=list(map(json.loads,beams.read_text().splitlines()))
    def count(items):
        return len({json.dumps(x,sort_keys=True) for x in items})
    pairs=[x['chosen'] for x in nodes]
    raw=[s['raw'] for x in nodes for s in x['samples'] if 'raw' in s]
    return dict(recommendations=len(raw),distinct_raw=count(raw),layers=len(nodes),
                duplicate_pairs=sum(count(pair)<len(pair) for pair in pairs),
                distinct_measured=count(r['config'] for r in rows[1:]),
                equal_to_default=sum(r['config']==rows[0]['config'] for r in rows[1:]))

def main():
    print('Latest event',load('status.json'))
    if load('failed.json'):print('Check queue.log for',load('failed.json'))
    path=root/'usage.jsonl'
    calls=[json.loads(s) for s in path.read_text().splitlines() if s.strip()] if path.exists() else []
    for w in load('manifest.json').get('workloads',[]):
        file=root/w/'rounds.csv'
        if not file.exists():continue
        with file.open() as f:rows=list(csv.DictReader(f))
        if not rows:continue
        selected=[u for u in calls if u['workload']==w]
        measured=[u for u in selected if u.get('hit') is not None and u.get('miss') is not None]
        hit=sum(u['hit'] for u in measured)
        miss=sum(u['miss'] for u in measured)
        pct=f'{100*hit/(hit+miss):.2f}%' if hit+miss else 'unreported'
        invalid=root/w/'invalid.jsonl'
        count=len(invalid.read_text().splitlines()) if invalid.exists() else 0
        last=rows[-1]
        print(w,last['round'],last['unit'],'baseline',rows[0]['throughput'],'best',last['best'],
              'gain%',last['best_gain_pct'],'invalid deployments',count,'calls',len(selected),
              'reported',len(measured),'hit',hit,'miss',miss,'cache',pct,
              'output',sum(u['completion'] for u in selected))
        rec=[u for u in measured if u['stage']=='recommend']
        rec_hit=sum(u['hit'] for u in rec)
        rec_in=sum(u['hit']+u['miss'] for u in rec)
        print('  recommendation cache',f'{100*rec_hit/rec_in:.2f}%' if rec_in else 'unreported',
              'sampling',diversity(root/w))

if __name__=='__main__':main()
