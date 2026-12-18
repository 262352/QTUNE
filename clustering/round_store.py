"""One SQLite file per experiment, with legacy read support."""
from contextlib import closing
import json
import re
import sqlite3

def _key(name):
    m=re.fullmatch(r'(\d+)-(measurement|decision|feedback)\.json',name)
    return (int(m[1]),m[2]) if m else None

def put(out,name,obj):
    key=_key(name)
    if not key:raise ValueError(name)
    payload=json.dumps(obj,ensure_ascii=False,allow_nan=False,separators=(',',':'))
    with closing(sqlite3.connect(out/'rounds.sqlite3',timeout=20)) as db,db:
        db.execute('CREATE TABLE IF NOT EXISTS records (round INTEGER, kind TEXT, payload TEXT NOT NULL, PRIMARY KEY(round,kind))')
        db.execute('INSERT OR REPLACE INTO records VALUES(?,?,?)',(*key,payload))

def read(out,name):
    key=_key(name)
    file=out/'rounds.sqlite3'
    if key and file.is_file():
        with closing(sqlite3.connect(file.resolve().as_uri()+'?mode=ro',uri=True,timeout=20)) as db:
            row=db.execute('SELECT payload FROM records WHERE round=? AND kind=?',key).fetchone()
            if row:return json.loads(row[0])
    return json.loads((out/name).read_text())

def migrate(out):
    files=[f for f in out.iterdir() if _key(f.name) and f.is_file() and not f.is_symlink()]
    for f in files:put(out,f.name,json.loads(f.read_text()))
    with closing(sqlite3.connect(out/'rounds.sqlite3')) as db:
        assert db.execute('PRAGMA integrity_check').fetchone()==('ok',)
        for f in files:
            row=db.execute('SELECT payload FROM records WHERE round=? AND kind=?',_key(f.name)).fetchone()
            if not row or json.loads(row[0])!=json.loads(f.read_text()):raise ValueError(f.name)
    return files

def link_outcome(out,i,h):
    """Join a decision at i-1 to its measured bundle at i, never infer per-knob effects."""
    name=f'{i-1}-decision.json'
    record=read(out,name)
    g=record.get('argument_graph')
    if not g:return
    if record['selected']!=h['trial']:raise ValueError('decision and applied delta differ')
    g['nodes']['outcome']=dict(kind='observation',round=i,reference=h['reference'],
        actual=h['metrics'],changes=h['trial'],diagnostics=h['outcome'])
    link=['final','evaluated_as','outcome']
    if link not in g['edges']:g['edges'].append(link)
    if 'stage_tables' in record:
        from stage_tables import feedback,stage_costs
        ref=record['reference_signals']
        checks=feedback(record['stage_tables'],record['decision']['pick'],ref,h['signals'],h['trial'])
        h['stage_feedback']=record['stage_feedback']=checks
        h['last_measured_costs']=record['measured_stage_costs']=stage_costs(ref,h['signals'])
        for layer,rows in record['stage_tables'].items():
            for row in rows:
                row['result']=next((v for v in checks[layer] if row['id']==v['id'] and row['expert']==v['expert']),None)
    impact=record.get('impact_dag',{})
    for node in impact.get('nodes',{}).values():
        if node['kind']=='metric':node['actual']=h['signals'].get(node['metric'])
        if node['kind']=='objective':node['actual']=h['metrics']['tps']
    put(out,name,record)

def learning_event(out,measured_round):
    """Read-only handoff. No fitting, retrieval or decisions."""
    if measured_round<1:raise ValueError('no intervention for baseline')
    d=read(out,f'{measured_round-1}-decision.json')
    g=d.get('argument_graph',{})
    if 'outcome' not in g.get('nodes',{}):return None
    return dict(version=2,stage_feedback=d.get("stage_feedback",{}),round=measured_round,configuration=d['selected'],
        evidence=g,impact=d['impact_dag'],outcome=g['nodes']['outcome'],
        incumbent_round=d['decision']['incumbent_round'])
