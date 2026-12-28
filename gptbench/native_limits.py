"""Bind GPTuner's copied MySQL metadata to the actual shared host and MySQL units."""
import json, shutil, math
from pathlib import Path
from core import save,sql
import psutil
G=1024**3
POOL='innodb_buffer_pool_size'
JOIN='join_buffer_size'
LOW='innodb_max_dirty_pages_pct_lwm'
HIGH='innodb_max_dirty_pages_pct'
def prepare(folder,src,keys,clients=10):
    dest=folder/'knowledge_collection/mysql'
    assert not dest.exists()
    shutil.copytree(src,dest)
    v=dict(sql('show global variables'))
    # The DiagTune fragment remains installed until the experiment takes the lock.
    # Only take the clean baseline settings, never candidate measurements.
    baseline=src.parent.parent/'tpcc/history.json'
    if baseline.exists():
        first=json.loads(baseline.read_text())[0]
        assert first['round']==0 and first['valid']
        v.update(first['actual'])
    limits={k.lower():(int(a),int(b)) for k,a,b in sql("select variable_name,min_value,max_value from performance_schema.variables_info where min_value regexp '^[0-9]+$' and max_value regexp '^[0-9]+$'")}
    available=psutil.virtual_memory().available
    cg=Path('/sys/fs/cgroup')
    if (cg/'memory.max').read_text().strip()!='max':
        available=min(available,int((cg/'memory.max').read_text())-int((cg/'memory.current').read_text()))
    budget=int(available*.75)
    unit=int(v['innodb_buffer_pool_instances'])*int(v['innodb_buffer_pool_chunk_size'])
    poolcap=int(.80*budget)//unit*unit
    perjoin=int(.15*budget/clients)//128*128
    assert poolcap>=int(v[POOL]) and perjoin>=int(v[JOIN])
    meta=dest/'knob_info/system_view.json'
    data=json.loads(meta.read_text())
    audit=dict(available=available,budget=budget,chunk=unit,poolcap=poolcap,joincap=perjoin)
    for k in keys:
        a=data[k]
        if k in limits:
            a['min_val'],a['max_val']=map(str,limits[k])
        a['reset_val']=v[k]
        file=dest/'structured_knowledge/normal'/(k+'.json')
        rec=json.loads(file.read_text())
        if k==POOL:
            a['min_val']=str(unit)
            a['max_val']=str(poolcap)
            rec.update(min_value=str(int(.70*budget)//unit*unit),max_value=str(poolcap))
        if k==JOIN:
            a['max_val']=str(perjoin)
            rec['max_value']=str(perjoin)
        if k=='innodb_autoextend_increment':
            rec['suggested_values']=[str(x).replace(' MB','') for x in rec['suggested_values']]
        if k=='net_write_timeout':
            rec['suggested_values']=[str(x).removesuffix(' s') for x in rec['suggested_values']]
        if k=='innodb_log_write_ahead_size':
            rec.update(max_value=str(min(int(v['innodb_page_size']),int(a['max_val']))))
            rec['suggested_values']=[str(x).replace('bytes','B') for x in rec['suggested_values']]
            rec['suggested_values']=[x for x in rec['suggested_values'] if x!='32 KB']
        save(file,rec)
        sf=dest/'structured_knowledge/special'/(k+'.json')
        sp=json.loads(sf.read_text())
        if sp['special_knob'] and not float(a['min_val'])<=float(sp['special_value'])<=float(a['max_val']):
            sp['special_knob']=False
            save(sf,sp)
    save(meta,data)
    save(folder/'bounds.json',audit)
    return audit

def project(values,bounds,info):
    out={}
    for k,value in values.items():
        a=info[k]
        if a['vartype']=='real':
            out[k]=round(float(value),6)
            continue
        x=int(value)
        step={POOL:bounds['chunk'],JOIN:128,'key_cache_block_size':512,'max_relay_log_size':4096,'query_prealloc_size':1024,'max_heap_table_size':1024}.get(k,1)
        if k=='innodb_log_write_ahead_size':x=1<<(x-1).bit_length()
        if k=='max_user_connections' and 0<x<10:x=10
        out[k]=max(int(a['min_val']),min(x//step*step,int(a['max_val'])))
    out[LOW]=min(out[LOW],out[HIGH])
    return out
