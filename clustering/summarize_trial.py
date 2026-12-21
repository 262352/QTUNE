import round_store
"""Report each candidate together with the decision that actually generated it."""
from pathlib import Path
from collections import Counter
from statistics import median
import sys,csv,json

def report(out):
    def read(file):return round_store.read(out,file)
    hist=read('history.json')
    base=hist[0]['config']|hist[0].get('static',{})
    rows=[]; choices=Counter();local=Counter();supports=Counter()
    for h in hist:
        i=h['round']
        prev=hist[i-1] if i else {}
        dec=read(f'{i-1}-decision.json') if i else {}
        feedback=read(f'{i}-feedback.json')
        m=read(f'{i}-measurement.json')
        api=prev.get('api',{})
        votes=dec.get('reports',{})
        def options(r):
            return [x['proposal'] for x in r.get('opportunities',[r]) if x.get('proposal')]
        def used_deltas(r):return [d for d in options(r) if d.items()<=h['trial'].items()]
        suggested=[k for k,v in votes.items() if options(v)]
        def applied(name,r):return dec.get('adoption',{}).get(name,{}).get('applied',used_deltas(r))
        used=[k for k in suggested if applied(k,votes[k])]
        tx=dec.get('transaction',{}).get('proposal',{})
        choices.update(h['trial'].keys());local.update(suggested);supports.update(used)
        rows.append(dict(round=i,tps=round(h['metrics']['tps'],3),p95_ms=h['metrics']['p95'],
            tps_gain_pct=round(100*(h['metrics']['tps']/hist[0]['metrics']['tps']-1),4),
            best_gain_pct=round(100*(h['best']['tps']/hist[0]['metrics']['tps']-1),4),
            accepted=int(h['accepted']),best_tps=round(h['best']['tps'],3),
            wall_s=round(h['measured_elapsed']-prev.get('measured_elapsed',0),3),
            bench_s=h['benchmark_seconds'],calls=api.get('calls',0),hit_pct=api.get('hit_pct',0),
            hit=api.get('prompt_cache_hit_tokens',0),miss=api.get('prompt_cache_miss_tokens',0),
            completion=api.get('completion_tokens',0),local_proposed=' '.join(suggested),
            sql_ms_per_commit=h.get('budget',{}).get('sql_ms_per_commit'),
            pool_size=len(dec.get('options',{}).get('pool',{})),picked=' '.join(dec.get('decision',{}).get('pick',[])),
            transaction_proposed=json.dumps(options(dec.get('transaction',{}))),transaction_used=json.dumps(applied('transaction',dec.get('transaction',{}))),
            resource_proposed=json.dumps(options(dec.get('resource',{}))),resource_used=json.dumps(applied('resource',dec.get('resource',{}))),
            branches=len(dec.get('election',{}).get('branches',{})),
            plans=len(dec.get('election',{}).get('plans',{})),
            clusters_reviewed=len((dec.get('diagnoses',{}).get('query') or {}).get('coverage',{})),
            **{n+'_'+tag:json.dumps(vals) for n in ('query','concurrency','persistence')
                for tag,vals in [('proposed',options(votes.get(n,dec.get(n,{})))),('used',applied(n,votes.get(n,dec.get(n,{}))))]},
            discussion_count=len(dec.get('discussion',{})),knob_count=len(h['trial']),
            contributors=' '.join(prev.get('contributors',[])),
            local_used=' '.join(used),changes=json.dumps(h['trial'],sort_keys=True),
            vs_original=json.dumps({k:v for k,v in (h['config']|h.get('static',{})).items() if v!=base[k]},sort_keys=True),
            **{state:sum(t['state']==state for t in feedback.values()) for state in ['faster','slower','stable','unknown']},
            **m['counters']))
    with (out/'rounds.csv.tmp').open('w') as f:
        w=csv.DictWriter(f,fieldnames=list(dict.fromkeys(k for row in rows for k in row)))
        w.writeheader();w.writerows(rows)
    (out/'rounds.csv.tmp').replace(out/'rounds.csv')
    a=rows[1:]
    if not a:return
    r=dict(rounds=len(a),accepted=[h['round'] for h in a if h['accepted']],local_proposals=dict(local),
           local_matched=dict(supports),tested=dict(choices),median_wall_s=median(h['wall_s'] for h in a),
           median_tps=median(h['tps'] for h in a),peak=max(h['tps'] for h in a),
           best=next(h['round'] for h in reversed(rows) if h['accepted']),
           hit_pct=round(100*sum(h['hit'] for h in a)/max(1,sum(h['hit']+h['miss'] for h in a)),2))
    (out/'analysis.json').write_text(json.dumps(r,indent=2))
    return r

if __name__=='__main__':report(Path(sys.argv[1]))
