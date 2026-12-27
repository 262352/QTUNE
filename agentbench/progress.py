"""Read-only progress summary. Does not query MySQL or DeepSeek."""
import csv, json
from pathlib import Path

root=Path(__file__).resolve().parents[1]/'state/agent50'
def load(name):
    return json.loads((root/name).read_text()) if (root/name).exists() else {}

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

if __name__=='__main__':main()
