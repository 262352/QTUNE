import round_store
"""Replay recorded observations with live DeepSeek; never deploy or execute SQL templates."""
from pathlib import Path
import sys,time
import cooperate as co
from core import save,STATE
import json
def replay(d):
    def read(name):return round_store.read(d,name)
    h=read('history.json')
    src=read('input.json')
    mapping=read('groups.json')
    ids,groups=mapping['ids'],mapping['groups']
    for row in h:
        obs=read(str(row['round'])+'-measurement.json')
        row['signals']=co.collect_signals(obs,groups)
    stats=read(str(h[-1]['round'])+'-feedback.json')
    s=co.snapshot()
    s['current']=h[0]['config']
    pre=read('original.json')
    s['io_limits']={k:max(pre[k],s['current'][k]) for k in (co.IO,co.IOM)}
    bounds=co.limits(s,s['current']|h[0]['static'])
    prefix=co.prompt(src,ids,groups,bounds)
    assert 'test OFF at low concurrency' not in prefix
    co.tool=lambda *args: 'offline replay: no live preview. Use recorded evidence.'
    result=co.council(src,ids,groups,stats,obs,s,bounds,prefix,h,{})
    result['replay']=dict(source=d.name,round=h[-1]['round'],executed=False)
    save(STATE/'opportunity_replay.json',result)
    assert result['selected'] and all(x['config']|x['static']!=(max(h,key=lambda r:r['metrics']['tps'])['config']|max(h,key=lambda r:r['metrics']['tps'])['static']|result['selected']) for x in h)
if __name__=='__main__':replay(Path(sys.argv[1]))
