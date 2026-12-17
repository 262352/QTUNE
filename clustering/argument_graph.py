"""Typed evidence and objections. Edges describe decisions and testable hypotheses."""
from concurrent.futures import ThreadPoolExecutor
from opportunities import choose
from review_coverage import allocate

def anchors(shared):
    # Commit service time includes I/O waits. Do not sum overlapping costs.
    s=shared['signals_for_review']
    return {k:v for k,v in s.items() if k in ('commit_ms','sql_ms_per_commit','row_lock_ms_per_commit',
        'physical_reads_per_commit','redo_bytes_per_commit') or k.endswith('.sql_ms_per_commit')
        or k in {c['metric'] for c in shared['candidates'].values()} or k.endswith('writes_per_commit')}

def parse_review(reply,pool,signals):
    items=reply.get('arguments')
    if not isinstance(items,list) or not items:
        raise ValueError('provide arguments for the supplied candidates')
    out=[]
    for item in items:
        if not isinstance(item,dict):raise ValueError('argument must be an object')
        target=item.get('target')
        step=item.get('step')
        metric=item.get('metric')
        if not isinstance(target,str) or target not in pool:raise ValueError('unknown target')
        if type(step)!=int or not 1<=step<=len(pool[target]['chain']):raise ValueError('invalid step')
        if not isinstance(metric,str) or metric not in signals:raise ValueError('use a measured metric key')
        relation=item.get('relation')
        if relation not in ('support','attack','uncertain'):raise ValueError('invalid relation')
        reason=item.get('reason')
        if not isinstance(reason,str) or not reason.strip():raise ValueError('missing argument')
        out.append(dict(target=target,step=step,metric=metric,observed=signals[metric],
                        relation=relation,reason=reason[:600]))
    return out

def exchange(ask,prefix,names,shared,base,seen,validate):
    pool=shared['candidates']
    if not pool:return {}
    signals=anchors(shared)
    assignments,_=allocate(pool,names,shared["measured_round"])
    def review(name):
        offset=1+shared['measured_round']%max(1,len(names)-1)
        peer=names[(names.index(name)+offset)%len(names)]
        targets=[k for k,c in pool.items() if peer in c['support']]
        task=dict(shared,phase='discuss',role='reviewer',expert=name,assigned_peer=peer,
                  inspect=assignments[name],assigned_claim=shared['diagnoses'][peer],signals_for_review=signals,peer_candidates=targets,
                  required_output=dict(assessment='review assigned claim against measurements',
                      interaction='effects across query, commit and resource use',
                      pick='array of compatible candidate IDs from any experts',revise={},risk='countereffect',
                      arguments=[dict(target='candidate ID',step='one-based integer',
                      relation='support, attack or uncertain',metric='signals_for_review key',
                      reason='observation and implication for this link')]))
        errors=[]
        prior=dict(peer=peer,inspect=assignments[name],pick=[],arguments=[])
        for _ in range(3):
            r=ask(prefix,task)
            try:
                if not all(isinstance(r.get(k),str) and r[k].strip() for k in ('assessment','interaction','risk')):
                    raise ValueError('supply assessment, interaction and risk')
                prior=dict(peer=peer,inspect=assignments[name],pick=[],arguments=[],**{k:r[k][:1000] for k in ('assessment','interaction','risk')})
                for item in (r.get('arguments') if isinstance(r.get('arguments'),list) else []):
                    try:prior['arguments'].extend(parse_review(dict(arguments=[item]),pool,signals))
                    except ValueError as err:errors.append(str(err))
                picks=r.get('pick')
                revise=r.get('revise') or {}
                if picks==[] and not revise:return name,dict(prior,errors=errors)
                proposal=choose(picks,pool,base,seen,validate,revise)
                return name,dict(prior,pick=picks,revise=revise,proposal=proposal,errors=errors)
            except ValueError as exc:
                errors.append(str(exc))
                task['correction']=dict(error=errors[-1],valid_ids=list(pool))
        return name,dict(prior,errors=errors)
    with ThreadPoolExecutor(max_workers=6) as workers:
        return dict(workers.map(review,names))

def index_reviews(reviews):
    return {f'{name}.{i}':dict(a,expert=name) for name,r in reviews.items()
            for i,a in enumerate(r['arguments'],1)}

def resolve(r,picks,args):
    # Graph annotations never veto a valid configuration or penalize a larger set.
    refs=r.get('basis')
    refs=refs if isinstance(refs,list) else []
    replies=r.get('responses')
    replies=replies if isinstance(replies,dict) else {}
    cited=[k for k in refs if isinstance(k,str) and k in args]
    answered={k:v for k,v in replies.items() if k in args and isinstance(v,str) and v.strip()}
    return dict(basis=cited,responses=answered,
        uncited_paths=sorted(set(picks)-{args[k]['target'] for k in cited}),
        unresolved=[k for k,a in args.items() if a['target'] in picks and a['relation']!='support' and k not in answered])

def graph(pool,args,decision,reviews):
    nodes={}
    edges=[]
    for k,x in pool.items():
        nodes[k]=dict(kind='proposal',settings=x['proposal'],metric=x['metric'],observed=x['observed'])
        obs='metric:'+x['metric']
        nodes[obs]=dict(kind='observation',value=x['observed'])
        edges.append([obs,'motivates',k])
        for n,other in enumerate(x.get('other_chains',[])):
            branch=f'{k}:alternative:{n}'
            nodes[branch]=dict(kind='hypothesis',expert=other['expert'],claim=other['chain'])
            edges.append([k,'predicts',branch])
        prev=k
        for i,step in enumerate(x['chain'],1):
            target=f'{k}:{i}'
            nodes[target]=dict(kind='hypothesis',claim=step)
            edges.append([prev,'predicts',target])
            prev=target
    for expert,r in reviews.items():
        key='bundle:'+expert
        nodes[key]=dict(kind='peer_plan',expert=expert,settings=r.get('proposal',{}),interaction=r.get('interaction'))
        for k in r['pick']:edges.append([k,'combined_in',key])
        if r.get('proposal') and r['proposal']==decision['proposal']:edges.append([key,'matches','final'])
    for key,a in args.items():
        nodes[key]=dict(kind='argument',**a)
        obs='metric:'+a['metric']
        nodes[obs]=dict(kind='observation',value=a['observed'])
        edges.append([obs,'evidence_for',key])
        edges.append(['bundle:'+a['expert'],'argues',key])
        edges.append([key,a['relation'],f"{a['target']}:{a['step']}"])
    nodes['final']=dict(kind='decision',settings=decision['proposal'],comparison=decision.get('comparison'))
    for k in decision['pick']:edges.append([k,'selected','final'])
    for k in decision.get('basis',[]):edges.append([k,'cited','final'])
    for k in decision.get('responses',{}):edges.append(['final','addresses',k])
    prev='final'
    for i,step in enumerate(decision.get('chain',[]),1):
        target=f'final:{i}'
        nodes[target]=dict(kind='hypothesis',claim=step)
        edges.append([prev,'predicts',target])
        prev=target
    examined={a['target'] for a in args.values()}
    return dict(nodes=nodes,edges=edges,unreviewed=sorted(set(pool)-examined))
