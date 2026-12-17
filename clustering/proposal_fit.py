"""Deterministic proposal formatting before discussion, never bypass deployment checks."""
from math import lcm
from knob_info import OP

def digest(value,keys,ids):
    if not isinstance(value,str):raise ValueError('use a listed query ID')
    value=value.strip().strip('`').casefold()
    matches=[k for k in keys if value==k.casefold()]
    if not matches:matches=[k for k in keys if value==ids[k].casefold()]
    if len(matches)!=1:raise ValueError('ambiguous or unknown focus, copy a digest from query_ids')
    return matches[0]

def identify(o,keys,ids,group,signals):
    if not keys:return o
    m=o.get('metric')
    if not isinstance(m,str):raise ValueError('supply metric')
    head,sep,tail=m.partition('.')
    f=o.get('focus')
    if head==group and m in signals and f==group:return o
    if sep and head!=group:
        k=digest(head,keys,ids)
        if f in (None,'',group,ids[k]):f=k
        m=k+'.'+tail
    k=digest(f,keys,ids)
    if not sep and k+'.'+m in signals:m=k+'.'+m
    if not m.startswith((k+'.',group+'.')):raise ValueError('metric and query ID disagree')
    return dict(o,focus=k,metric=m)

def fit(raw,base,bounds,chunk):
    if not isinstance(raw,dict) or not set(raw)<=set(bounds) or any(type(v)!=int for v in raw.values()):
        raise ValueError('use executable keys with integer values')
    d=raw.copy()
    def require(key,value):
        if key in d and d[key]!=value:raise ValueError('conflicting explicit dependency '+key)
        if base.get(key)!=value:d[key]=value
    if d.get(OP+'batched_key_access'):
        require(OP+'mrr',1)
        require(OP+'mrr_cost_based',0)
    for lo,hi in [('innodb_io_capacity','innodb_io_capacity_max'),('innodb_write_io_threads','innodb_doublewrite_pages')]:
        if lo in d and hi in base and d[lo]>d.get(hi,base[hi]):require(hi,d[lo])
    instances='innodb_buffer_pool_instances'
    cleaners='innodb_page_cleaners'
    pool='innodb_buffer_pool_size'
    if instances in d and d[instances]<base.get(cleaners,0):require(cleaners,d[instances])
    if instances in d and pool in base and chunk and d[instances]>0 and base[pool]%(chunk*d[instances]):
        d.setdefault(pool,base[pool])
    for k,v in list(d.items()):
        if k not in bounds:raise ValueError('unsupported dependency '+k)
        low,high,step=bounds[k]
        if k==pool and chunk:
            n=d.get(instances,base.get(instances,1))
            if n<=0:raise ValueError('invalid instances')
            step=lcm(step,chunk*n)
        if step<=1:continue
        a,b=((low+step-1)//step)*step,high//step*step
        if a>b or v<=0:raise ValueError('invalid range for '+k)
        adjusted=min(b,max(a,((v+step//2)//step)*step))
        if (adjusted-base[k])*(v-base[k])<0:raise ValueError('repair reverses direction for '+k)
        if v!=base[k] and adjusted==base[k]:raise ValueError('no effective change for '+k+' use a legal step '+str(step))
        d[k]=adjusted
    return d
