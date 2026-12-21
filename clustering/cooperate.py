"""Shared knowledge, independent proposals, all-expert peer review and one TPS decision."""
import csv, json, time, math, re
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from interaction import build,compact
from layers import context,budget
from opportunities import RULES,family,eligible,history_state,normalize,candidates,choose,outcomes
from formal import STATIC
from discussion import request_format
import blackboard
import trial
import stage_tables as stage
from argument_graph import anchors
from proposal_fit import digest,identify,fit
from core import ROOT, STATE, SRC, ask, sql, save, KNOBS, public_templates
from resources import plan,validate,POOL,REDO,TMP,IO,IOM,SESSION,snapshot
from probe import bind,templates
from estimates import summarize
from feedback import plan_signals
import subprocess

from knob_info import ADDED,SW,decode,compact as catalog,OP
M=1024**2
EXTRA={
'innodb_old_blocks_pct':(5,95,1),'innodb_old_blocks_time':(0,5000,1),
'innodb_adaptive_flushing_lwm':(1,60,1),'innodb_read_ahead_threshold':(0,64,1),
'innodb_change_buffer_max_size':(0,50,1),'innodb_purge_batch_size':(50,1000,1),
'innodb_sync_spin_loops':(0,100,1),'innodb_spin_wait_delay':(0,30,1),
'optimizer_search_depth':(0,62,1),'optimizer_prune_level':(0,1,1),
'eq_range_index_dive_limit':(0,1000,1),'innodb_buffer_pool_instances':(1,8,1)}
EXTRA.update(ADDED);EXTRA.update(SW)
def current():
    vs=dict(sql('SHOW GLOBAL VARIABLES'))
    return decode(vs,[*STATIC,*EXTRA])

def limits(s,b):
    import sys,yaml
    vendor=ROOT.parent/'DTune/vendor/DiagTune'
    sys.path.append(str(vendor))
    from diagtune.validators.config_validator import ConfigValidator
    rules=yaml.safe_load((vendor/'config/mysql_knob_ranges.yaml').read_text())['ranges']
    dt=ConfigValidator([],rules).resolve_ranges(dict(b,memory_bytes=s['system']['effective_total'],
          cpu_cores=s['system']['cpus'],max_connections=s['connections']))
    cap=min(dt[IO]['max'],dt[IOM]['max'])
    s.update(io_limits={IO:cap,IOM:dt[IOM]['max']},baseline_config=dict(b),pool_step=s['pool_chunk'])
    p=plan(s)
    bounds={}
    registry=json.loads((STATE/'mysql_knobs.json').read_text())['variables']
    for k in sorted(b):
        if k in SW:
            bounds[k]=[0,1,1]
            continue
        rec=registry[k]
        lo,hi=int(rec['instance_min']),int(rec['instance_max'])
        d=dt.get(k,{})
        lo,hi=max(lo,d.get('min',lo)),min(hi,d.get('max',hi))
        if k in KNOBS:
            a,z=p['bounds'][k]
            lo,hi=max(a,lo),min(z,hi)
        if k=='innodb_doublewrite_pages':lo=max(1,lo)
        if k=='range_optimizer_max_mem_size':
            lo,hi=1,min(hi,p['memory_growth']//s['connections'])
        step=p['steps'].get(k,1)
        lo,hi=((lo+step-1)//step)*step,hi//step*step
        if lo>hi:raise ValueError('Empty interval '+k)
        bounds[k]=[lo,hi,step]
    return bounds

def check(c,bounds,s):
    if set(c)!=set(bounds):raise ValueError('Only the listed executable keys allowed')
    for k,v in c.items():
        lo,hi,step=bounds[k]
        if type(v)==int and v==s.get('baseline_config',{}).get(k) and k==POOL:continue
        if type(v)!=int or not lo<=v<=hi or v%step:raise ValueError(f'{k} must be integer in {lo}..{hi} step {step}')
    if c.get('innodb_doublewrite_pages',512)<c.get('innodb_write_io_threads',1):raise ValueError('doublewrite pages must cover write threads')
    if c.get(OP+'batched_key_access') and (not c.get(OP+'mrr') or c.get(OP+'mrr_cost_based')):raise ValueError('BKA requires mrr=1 and mrr_cost_based=0')
    if c['innodb_page_cleaners']>c['innodb_buffer_pool_instances']:raise ValueError('cleaners exceed pool instances')
    if c[POOL]%(s['pool_chunk']*c['innodb_buffer_pool_instances']):raise ValueError('pool must align to chunk x instances')
    p=plan(s,temp_per_session=2*max(c[TMP],s['current'][TMP]))
    cost=validate({k:c[k] for k in KNOBS},s,p)
    if cost+c['range_optimizer_max_mem_size']*s['connections']>p['memory_growth']:
        raise ValueError('Combined allocation including range optimizer exceeds budget')

def knowledge(bounds):return catalog(bounds)

def pack(x):return json.dumps(x,sort_keys=True,separators=(',',':'))

def prompt(src,ids,groups,bounds):
    edges,_=compact(build(src,ids,groups,{}))
    return (RULES.split('Phase discuss:')[0]+blackboard.RULES+trial.PREFIX[trial.PREFIX.index('Query optimization notes'):trial.PREFIX.index('Local role:')]+
        '\nCatalog: '+pack(knowledge(bounds))+'\nExecutable: '+pack(bounds)+
        '\nQuery index: '+trial.profile(src,ids).split('Fixed plan index')[-1]+
        '\nAccess [table,mode,columns]: '+pack(edges)+'\nGroups: '+pack(groups))

def tool(r,ids,allowed,bounds):
    twitter=any(x.startswith('W') for x in ids.values())
    db='qttwitter' if twitter else 'tpcc'
    if r.get('tool')=='table_stats':
        # Local data kept anonymous; this is cumulative since restart, including warmup.
        return dict(cumulative_since_restart=[list(map(int,x)) for x in sql(f"SELECT COUNT_READ,COUNT_WRITE FROM performance_schema.table_io_waits_summary_by_table WHERE object_schema='{db}' ORDER BY object_name")])
    i=r.get('id');d=r.get('settings',{})
    if i not in allowed or not isinstance(d,dict) or not set(d)<=set(SESSION)|set(SW)|{'range_optimizer_max_mem_size','optimizer_search_depth','optimizer_prune_level','eq_range_index_dive_limit'}:return 'unsupported'
    for k,v in d.items():
        lo,hi,step=bounds[k]
        if type(v)!=int or not lo<=v<=hi or v%step:return 'invalid preview value'
    q=ids[i]
    if not re.fullmatch('W0[1-7]' if twitter else 'T[0-9]{2}',q):return 'unknown template'
    records=templates()['twitter'] if twitter else public_templates()
    stmt=bind(records[int(q[1:])-1]['sql'],1)
    if not stmt.startswith('select ') or ';' in stmt:return 'only public SELECT supported'
    def preview(delta):
        cmd=''.join(("SET SESSION optimizer_switch='"+k[len(OP):]+"="+('on' if v else 'off')+"';") if k in SW else f'SET SESSION {k}={v};' for k,v in delta.items())+'EXPLAIN FORMAT=JSON '+stmt
        raw=subprocess.check_output(['mysql','-NB','--raw',db,'-e',cmd],timeout=12,text=True)
        return plan_signals(summarize(json.loads(raw)))
    return dict(last_measured_plan=preview({}),preview=preview(d),estimate_only=True)

def triggers(reports,hot,stats):
    links={}
    for a,x in reports.items():
        for b,y in reports.items():
            if a>=b:continue
            dx,dy=x['proposal'],y['proposal']
            unequal=[k for k in dx.keys()&dy.keys() if dx[k]!=dy[k]]
            overlap=[t for t,(share,_,modes,parts,_) in hot.items() if (dx or dy) and share>=.1 and
                {a,b}==set(sorted(parts,key=parts.get,reverse=True)[:2]) and
                min(parts.get(a,0),parts.get(b,0))>=.03 and set(modes)&{'locking_read','update','insert','delete'}]
            if unequal or overlap:
                links[a,b]=dict(disagree=sorted(unequal),shared_hot_objects=overlap)
    return links

def collect_signals(obs,groups):
    signals={'tps':obs['metrics']['tps']}
    def add(prefix,obj):
        for k,v in obj.items():
            if isinstance(v,dict):add(prefix+k+'.',v)
            elif type(v) in (int,float):signals[prefix+k]=v
    costs=budget(obs,groups)
    for k,v in costs.pop('group_sql_ms_per_commit').items():
        if v is not None:signals[k+'.sql_ms_per_commit']=v
    add('',costs)
    add('counter.',obs['counters'])
    add('pages.',obs['pages'])
    total=obs['pages'].get('Innodb_buffer_pool_pages_total')
    dirty=obs['pages'].get('Innodb_buffer_pool_pages_dirty')
    if total and dirty is not None:signals['io.dirty_fraction']=round(dirty/total,6)
    io=obs.get('io',{})
    add('io.',{k:v for k,v in io.items() if k not in ('tails','start','window_s')})
    commits=signals.get('commits',0)
    if commits:
        for k,v in list(signals.items()):
            if k.startswith('io.files.') and k.endswith('.writes'):
                signals[k+'_per_commit']=round(v/commits,5)
    age=signals.get('io.end.checkpoint_age_bytes')
    capacity=obs.get('config',{}).get(REDO)
    if capacity and age is not None:signals['io.checkpoint_fraction']=round(age/capacity,6)
    add('commit.',io.get('tails',{}).get('commit',{}))
    for row in obs.get('rows',[]):
        k=row['id']
        if row['calls']:
            add(k+'.',dict(mean_ms=round(row['ps']/row['calls']/1e9,6),
                           examined_per_call=round(row['examined']/row['calls'],4),
                           **io.get('tails',{}).get(k,{})))
    return signals


def council(src,ids,groups,stats,obs,s,bounds,prefix,h,prev):
    t=time.perf_counter()
    graph=build(src,ids,groups,stats);_,hot=compact(graph)
    graph_ms=(time.perf_counter()-t)*1000
    ref=max(h,key=lambda x:x['metrics']['tps'])
    base=ref['config']|ref['static']
    metrics={k:dict(state=x['state'],delta_pct=x['change_pct'],calls=x['calls'],mean_ms=round(x['mean_ms'] or 0,4),time_share=x['time_fraction'],sort_merges=x['sort_merges'],tmp_disk=x['tmp_disk'],examined_per_call=round(x.get('examined',0)/max(1,x['calls']),2)) for k,x in stats.items()}
    stages=context(obs,groups,h)
    common=dict(transaction_budget=stages,clients=10,incumbent=base,history=[[x['round'],x['trial'],round(x['metrics']['tps'],2),x['accepted']] for x in h],
        measured_config=h[-1]['config']|h[-1]['static'],measured_round=h[-1]['round'],incumbent_round=ref['round'],
        measured=obs['metrics'],counters=obs['counters'],cores=obs['avg_container_cores'],hot=hot,
        pages=obs['pages'],connections=s['connections'],cpu_limit=s['system']['cpus'],available_bytes=s['system']['available'],
        disk_free=min(d['free'] for d in s['disks'].values()),workload_bytes=obs['tpcc_bytes'])
    measured=obs.get('io',{})
    tails=measured.get('tails',{})
    for k in metrics:
        metrics[k].update(tails.get(k,{}))
    signals=collect_signals(obs,groups)
    h[-1]['signals']=signals
    past=outcomes(h)
    seen,uses,losses=history_state(h)
    common.update(incumbent_tps=ref['metrics']['tps'],last_observed_tps=obs['metrics']['tps'],
                  incumbent_budget=ref.get('budget',{}),io={k:v for k,v in measured.items() if k!='tails'},commit_tail=tails.get('commit'),
                  trials_by_knob=dict(uses),losses_by_knob=dict(losses),joint_feedback=past[-8:])
    common['last_trial']=dict(chain=h[-2].get('joint_chain',[]),actual=h[-1].get('outcome',[])) if len(h)>1 else {}
    common['stage_costs']=h[-1].get('last_measured_costs') or stage.stage_costs(ref.get('signals',{}),signals)
    common['last_stage_feedback']=h[-1].get('stage_feedback',{})
    common['incumbent_signals']=ref.get('signals',{})
    common['execution_costs']={k:v for k,v in signals.items() if k.endswith('writes_per_commit') or k in ('commit_ms','sql_ms_per_commit','row_lock_ms_per_commit')}
    common.update(memory_growth_bytes=plan(s)['memory_growth'],pool_chunk=s.get('pool_chunk'),
                  contributors_history=[r.get('contributors',[]) for r in h[:-1]])
    def validate_config(cfg):
        check(cfg,bounds,s)
    def expert(name,role,keys,extra):
        allowed=sorted(bounds)
        selected={k:v for k,v in signals.items() if k.split('.')[0] in keys or
                  (role=='query' and k.split('.')[0] in groups) or k.startswith(name+'.') or (role!='query' and k.split('.')[0] not in ids)}
        selected={k:v for k,v in selected.items() if k not in ('tps','commits') and not k.endswith('.samples')}
        task=dict(common,phase="diagnose",role=role,required_output=request_format(role),expert=name,allowed_knobs=allowed,signals=selected,
                  previous=prev.get(name),query_ids={k:ids[k] for k in keys},**extra)
        inventory=stage.routes(bounds,base,h,stage.scope(role))
        if role=='query':
            task['required_output']['coverage']={g:'brief finding or handoff' for g in groups}
        task['inspect_by_mechanism']=inventory
        task['recent_interventions']=[r['trial'] for r in h[-4:] if r['trial']]
        task['own_feedback']=[x for x in h[-1].get('stage_feedback',{}).get(stage.scope(role),[]) if x['expert']==name]
        trace=[]; rejected=[]; found=[]; blocked=None; diag=None; coverage={}
        for attempt in range(3):
            r=ask(prefix,task)
            if role=='query' and r.get('tool')=='explain' and not trace:
                try:
                    r=dict(r,id=digest(r.get('id'),keys,ids))
                    value=tool(r,ids,keys,bounds)
                except (ValueError,KeyError,TypeError,subprocess.SubprocessError):value='preview unavailable'
                trace.append(dict(id=r.get('id'),settings=r.get('settings'),result=value))
                task['tool_result']=trace
                continue
            evidence=r.get('evidence')
            opts=r.get('chains')
            if not isinstance(evidence,str) or not evidence.strip() or not isinstance(opts,list):
                rejected.append('need evidence string and chains array')
                task['correction']=rejected[-1]
                continue
            diag=dict(evidence=evidence)
            if role=='query' and isinstance(r.get('coverage'),dict):
                coverage.update({k:v for k,v in r['coverage'].items() if k in groups and isinstance(v,str) and v.strip()})
                diag['coverage']=coverage
            if not opts:
                if found:break
                blocked=evidence
                if attempt==0 and inventory:
                    task['correction']=dict(previous=evidence[-260:],check_alternatives=inventory,
                        instruction='Inspect a different work or coordination mechanism. A cheap or stable operation can still have reducible cost. A missing direct counter does not rule out a testable indirect hypothesis. Do not fabricate actions. Explain a genuine abstention.')
                    continue
                break
            for opt in opts:
                try:
                    if not isinstance(opt,dict):raise ValueError('chain entry must be an object')
                    if not opt.get('chain') and isinstance(opt.get('prediction'),str):
                        opt=dict(opt,chain=[opt['prediction']])
                    steps=opt.get('chain')
                    if not isinstance(steps,list) or not steps or not all(isinstance(t,str) and t.strip() for t in steps):
                        steps=['local effect unresolved']
                    if not isinstance(opt.get('risk'),str) or not opt['risk'].strip():
                        opt=dict(opt,risk='unknown')
                    opt=dict(opt,evidence=opt.get('why') or evidence,prediction=' -> '.join(steps))
                    original=opt.get('proposal')
                    if role=='query':
                        head=str(opt.get('metric','')).split('.')[0]
                        focus=opt.get('focus')
                        if head in groups:
                            opt=identify(opt,groups[head],ids,head,selected)
                        else:
                            key=digest(head if head in ids else focus,keys,ids)
                            group=next((g for g,items in groups.items() if key in items),name)
                            opt=identify(opt,groups.get(group,keys),ids,group,selected)
                    opt['proposal']=fit(original,base,bounds,s.get('pool_chunk'))
                    o=normalize(opt,allowed,selected,list(keys)+list(groups) if role=='query' else [],base,seen,validate_config)
                    if original!=opt['proposal']:
                        o['requested']=original
                        o['adjusted']=opt['proposal']
                    o['chain']=steps
                    o['direction']=opt.get('direction') if opt.get('direction') in ('up','down') else 'unknown'
                    o['mechanism']=str(opt.get('mechanism') or '')[:150]

                    if 'innodb_adaptive_hash_index_parts' in o['proposal'] and not measured.get('hash_latch_wait_ms'):
                        o.update(limitation='No measured hash latch waits')
                    if role=='resource' and not measured.get('files'):
                        o.update(limitation='No interval file telemetry in this recording')
                    if role=='query' and any(k.startswith(OP) for k in o['proposal']):
                        if not any(t.get('id')==o['focus'] and t['settings']==o['proposal'] and isinstance(t['result'],dict) and t['result'].get('preview')!=t['result'].get('last_measured_plan') for t in trace):
                            o['limitation']='No verified plan change'
                    if any(o['proposal']==x['proposal'] for x in found):continue
                    found.append(o)
                except ValueError as e:
                    msg=str(e)
                    if isinstance(opt,dict) and isinstance(opt.get('proposal'),dict):
                        msg+=' '+str({k:(v,base[k]) for k,v in opt['proposal'].items() if k in base})[:280]
                    rejected.append(msg)
            if found:
                if role=='query' and not attempt and set(groups)-coverage.keys():
                    task['correction']=dict(missing=sorted(set(groups)-coverage.keys()),instruction='Complete coverage with short reasoning by cluster. Earlier actions retained. Add any missed chains.')
                    continue
                blocked=None
                break
            task['correction']=dict(errors=rejected[-5:],query_ids=keys,unmeasured={k:base[k] for group in inventory.values() for k in group if not uses[k]},
                 instruction='Compare (requested,incumbent) pairs. Switch mechanism after repeats. Use exact IDs, bounds and dependencies. If infeasible report what prevents adjustment.')
            if blocked and attempt:break
        return dict(**(found[0] if found else dict(proposal={},evidence=blocked or 'no valid candidate')),
                    diagnosis=diag,opportunities=found,tools=trace,rejected=rejected,blocked=None if found else blocked or 'invalid output')
    common_costs=dict(top_queries={k:metrics[k] for k in sorted(ids,key=lambda i:-stats[i]['priority'])[:8]})
    def run(name):
        if name=='query':
            return expert(name,name,sorted(ids),dict(queries=metrics,clusters=groups))
        return expert(name,name,[],common_costs)
    names=list(blackboard.ROLES)
    all_reports={}
    if len(h)==1:
        # Warm the shared system prefix with a useful call.
        all_reports['query']=run(names.pop(0))
    with ThreadPoolExecutor(max_workers=4) as workers:
        all_reports.update(zip(names,workers.map(run,names)))
    reports={'query':all_reports['query']}
    links={a+'-'+b:r for (a,b),r in triggers(all_reports,hot,stats).items()}
    diagnoses={k:v['diagnosis'] for k,v in all_reports.items()}
    missing=[k for k,v in diagnoses.items() if v is None]
    h[-1]['proposal_reference']=ref['round']
    h[-1]['reserve']=stage.reserve(all_reports)
    reopened=stage.recover(h,ref,all_reports,seen,validate_config)
    pool=candidates(all_reports,h)
    h[-1]['proposed_keys']=sorted({k for v in pool.values() for k in v['proposal']})
    rows=stage.tables(all_reports,pool)
    table_ids={k:list(dict.fromkeys(x['id'] for x in items if x['id'])) for k,items in rows.items()}
    conflicts={}
    for label,item in pool.items():
        for k,v in item['proposal'].items():conflicts.setdefault(k,{})[label]=v
    conflicts={k:v for k,v in conflicts.items() if len(set(v.values()))>1}
    shared=dict(common,**common_costs,diagnoses=diagnoses,candidates=pool,conflicts=conflicts,links=links,
                blocked={k:v['blocked'] for k,v in all_reports.items() if v['blocked']},
                previous_adoption=prev)
    shared['opportunity_tables']=table_ids
    shared['signals_for_review']=signals
    shared['signals_for_review']=anchors(shared)
    election,verdict,discussion,impact,annotations,evidence_graph=blackboard.discuss(
        ask,prefix,shared,base,seen,validate_config,ref['signals'])
    picked=verdict['pick']
    verdict.update(incumbent_round=ref['round'],incumbent_tps=ref['metrics']['tps'],missing_diagnoses=missing)
    delta=verdict['proposal']
    if delta:validate_config(base|delta)
    choices=[dict(pool[k],metric=metric,reference_value=ref.get('signals',{}).get(metric))
             for k in picked for metric in sorted({m for _,m in pool[k]['targets']})]
    h[-1]['choices']=choices
    h[-1]['joint_chain']=verdict.get('chain',[])
    adopted={}
    for name,r in all_reports.items():
        adopted[name]=dict(proposed=[o['proposal'] for o in r['opportunities']],
            applied=[{k:delta[k] for k in pool[i]['proposal']} for i in picked if name in pool[i]['support']],
            blocked=r['blocked'])
    h[-1]['contributors']=[n for n,v in adopted.items() if v['applied']]
    return dict(stage_tables=rows,reopened=reopened,reference_signals=ref['signals'],
        election=election,impact_dag=impact,annotations=annotations,argument_graph=evidence_graph,discussion=discussion,diagnoses=diagnoses,reports=reports,links=links,concurrency=all_reports["concurrency"],persistence=all_reports["persistence"],resource=all_reports["resource"],transaction_budget=stages,
        options=dict(pool=pool,conflicts=conflicts),adoption=adopted,decision=verdict,
        feedback=past,selected=delta,graph=graph,graph_ms=round(graph_ms,3))
