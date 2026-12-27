"""Per-workload selection, interval validation and beam expansion."""
import math
from upstream import (D, H, K, N, R, LOW, HIGH, append, call, catalog, compact, rank,
                      read, save)

def ids(obj):
    if not isinstance(obj,dict):raise ValueError('return a JSON object')
    return {str(k).lower().strip():v for k,v in obj.items()}

def number(x):
    if isinstance(x,bool) or not str(x).strip().replace('.','',1).isdigit() or not float(x).is_integer():
        raise ValueError('use integral values in native units')
    return int(x) if isinstance(x,int) else int(float(x))

def intervals(selection,details,obj):
    src=ids(obj)
    out={}
    for i in selection:
        d=details[i]
        base=dict(type=d['type'],description=d['description'])
        if 'enum_values' in d:
            out[i]=dict(base,min_value=None,max_value=None,enum_values=d['enum_values'])
            continue
        r=src.get(i)
        if not isinstance(r,dict):raise ValueError('missing range for '+i)
        unit=d['unit']
        lo=max(d['min'],number(r['min_value']))
        hi=min(d['max'],number(r['max_value']))
        lo=((lo+unit-1)//unit)*unit
        hi=(hi//unit)*unit
        if d.get('powers_of_two'):
            lo=1<<(lo-1).bit_length()
            hi=1<<(hi.bit_length()-1)
            base['powers_of_two']=True
        if lo>hi:raise ValueError(i+' interval outside hardware or system domain')
        step=min(max(unit,number(r.get('step',unit))//unit*unit),max(unit,hi-lo))
        out[i]=dict(base,min_value=lo,max_value=hi,step=step,unit=unit)
        sp=r.get('special_value')
        if str(sp).isdigit() and d['min']<=int(sp)<=d['max'] and not int(sp)%unit:
            out[i]['special_value']=int(sp)
    return out

def init(w,profile,v,fixed):
    folder=D/w
    names,brief,full=catalog(v,fixed)
    selected=folder/'selection.json'
    if not selected.exists():
        err=''
        for _ in range(4):
            result=call(w,'select',profile,dict(knob_num=N,knobs=compact(brief)),
                        'Output a JSON object with key "knobs" containing exactly 20 distinct provided knob IDs.',repair=err)
            a=result.get('knobs',[]) if isinstance(result,dict) else result
            if isinstance(a,list) and len(a)==N and len(set(a))==N and all(i in names for i in a):
                save(selected,dict(candidates=names,names={i:names[i] for i in a}))
                break
            err='List exactly 20 unique IDs from the candidate list. Check for invalid IDs.'
        else:raise RuntimeError('invalid knob selection')
    data=read(selected)
    assert names==data['candidates']
    chosen=data['names']
    limits=folder/'ranges.json'
    if not limits.exists():
        err=''
        for _ in range(4):
            try:
                result=call(w,'prune',profile,dict(knob=compact({i:full[i] for i in chosen})),
                    'Output one JSON object keyed by knob ID. For every numeric ID give integer '
                    'min_value, max_value, step and optional special_value in the given units. '
                    'Keep all allowed enum values.',repair=err)
                bounds=intervals(chosen,full,result)
                save(limits,dict(raw=result,bounds=bounds))
                break
            except (ValueError,KeyError,TypeError) as exc:err=str(exc)
        else:raise RuntimeError('invalid intervals '+err)
    return chosen,read(limits)['bounds']

def validate(raw,bounds,names,base):
    raw=ids(raw)
    if set(raw)!=set(bounds):
        raise ValueError('return all and only selected IDs. Missing '+str(sorted(set(bounds)-set(raw))))
    out={}
    for i,d in bounds.items():
        if 'enum_values' in d:
            allowed={str(x).lower():x for x in d['enum_values']}
            x=str(raw[i]).lower()
            if x not in allowed:raise ValueError('use exact enum for '+i)
            out[i]=allowed[x]
            continue
        x=number(raw[i])
        lo,hi,step=d['min_value'],d['max_value'],d['step']
        if x!=d.get('special_value'):
            if not lo<=x<=hi:raise ValueError(f'{i} outside {lo}..{hi}')
            if d.get('powers_of_two'):
                x=min(hi,max(lo,1<<round(math.log2(x))))
            else:
                x=min(hi,lo+round((x-lo)/step)*step)
        out[i]=x
    values={names[i]:x for i,x in out.items()}
    if values.get(LOW,float(base[LOW]))>values.get(HIGH,float(base[HIGH])):
        raise ValueError('dirty-page low water mark may not exceed target')
    return out

def unique(candidates):
    # Section 7.1: deduplicate after conversion to native MySQL units, before
    # computing the centroid. Preserve first occurrence for stable rank ties.
    return list({compact(x):x for x in candidates}.values())

def rank_layer(candidates,bounds):
    pool=unique(candidates)
    if len(pool)<K:raise ValueError('insufficient distinct configurations')
    return rank(pool,bounds)

def expand(w,layer,profile,names,bounds,base,rows):
    # A deterministic prefix for all siblings and subsequent layers. Never memoize completions.
    memory=sorted(rows,key=lambda x:-x['throughput'])[:H]
    history='\n'.join(f"Task {i}: Throughput: {x['throughput']:.6f} Knob Configuration: "
                      f"{compact(x['knob'])} Metrics: {compact(x['metric'])}" for i,x in enumerate(memory,1))
    static=dict(knob=compact(bounds),db_metric='throughput',history=history)
    candidates=[]
    records=[]
    for parent in rows[-K:] if len(rows)>1 else rows:
        fields=dict(static,last_knob=compact(parent['knob']),performance=parent['throughput'],
                    now_inner_metric=compact(parent['metric']))
        err=''
        obtained=0
        for _ in range(R+4):
            try:
                raw=call(w,'recommend',profile,fields,
                         'Return a flat JSON object with every listed knob ID exactly once and no extra keys. '
                         'Use native integers within min_value and max_value, or listed special values or enums. '
                         'Respect step size and dependencies. No explanations.',layer,err)
                x=validate(raw,bounds,names,base)
                records.append(dict(parent=parent['round'],raw=raw,checked=x))
                candidates.append(x)
                obtained+=1
                err=''
                if obtained==R:break
            except (ValueError,TypeError,KeyError) as exc:
                err=str(exc)
                records.append(dict(parent=parent['round'],rejected=err[:240]))
        if obtained<R:raise RuntimeError('insufficient valid children: '+err)
    # The paper does not specify what to do when all samples collapse.
    # Request replacements only for missing beam slots, within a bounded budget.
    for j in range(5):
        if len(unique(candidates))>=K:break
        parent=rows[-1-(j%min(K,len(rows)))]
        fields=dict(static,last_knob=compact(parent['knob']),performance=parent['throughput'],
                    now_inner_metric=compact(parent['metric']))
        avoid='Duplicate candidates. Suggest a different feasible refinement from '+compact(unique(candidates))
        try:
            raw=call(w,'recommend',profile,fields,
                     'Return a flat JSON object with every listed knob ID exactly once and no extra keys. '
                     'Use native integers within min_value and max_value, or listed special values or enums. '
                     'Respect step size and dependencies. No explanations.',layer,avoid)
            x=validate(raw,bounds,names,base)
            records.append(dict(parent=parent['round'],raw=raw,checked=x,replacement=True))
            candidates.append(x)
        except (ValueError,TypeError,KeyError) as exc:
            records.append(dict(parent=parent['round'],rejected=str(exc)[:240],replacement=True))
    beam=rank_layer(candidates,bounds)
    assert len(beam)==K
    append(D/w/'beams.jsonl',dict(layer=layer,samples=records,chosen=beam))
    return beam
