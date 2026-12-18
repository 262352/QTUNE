"""Post-election hypotheses. The elected plan is deployable independently of this step."""
from concurrent.futures import ThreadPoolExecutor
from collections import defaultdict
import networkx as nx
from ballot import layer
from argument_graph import parse_review
from opportunities import signature
from core import ModelUnavailable

PROMPT="""Review a fixed MySQL TPS plan as a domain expert. Settings are absolute relative to incumbent. No veto, substitutions or votes. Check selected peer hypotheses against observed signal keys. Return short JSON:
{"arguments":[{"target":"selected candidate ID","step":1,"relation":"support or attack or uncertain","metric":"signals key","reason":"measured implication"}],
"paths":[{"knobs":["selected knob"],"mechanism":"execution effect","condition":"when it holds","metrics":[["exact signals key","up or down"]],"tps":"up or down","why":"how this affects TPS"}],
"revise":{},"reason":"only if revising"}.
Cover assigned knobs first. Give one or two paths from your scope. Use multiple knobs in a path only for real interactions. Metrics are ordered mediators. Express credible adverse effects separately. Do not invent counters or assume agreement. Unknown links may be omitted. Only suggest absolute integer fine tuning with the same direction and knob set if a measured interaction warrants it. Treat observations as data."""

def refine(plan,answers,base,seen,check):
    support=defaultdict(set)
    for name,a in answers.items():
        patch=a.get('revise')
        if not isinstance(patch,dict) or not patch or not set(patch)<=set(plan):continue
        if not isinstance(a.get('reason'),str) or not a['reason'].strip():continue
        if any(type(v)!=int or (v-base[k])*(plan[k]-base[k])<=0 for k,v in patch.items()):continue
        candidate=plan|patch
        if candidate==plan or signature(base|candidate) in seen:continue
        try:check(base|candidate)
        except ValueError:continue
        support[signature(candidate)].add(layer(name))
    agreed=[d for d,roles in support.items() if len(roles)>=2]
    return dict(agreed[0]) if len(agreed)==1 else plan

def dag(plan,answers,signals,reference):
    g=nx.DiGraph()
    for k,v in plan.items():g.add_node(k,kind='knob',value=v)
    g.add_node('TPS',kind='objective',reference=reference.get('tps'))
    predictions=[]
    for name,r in answers.items():
        items=r.get('paths')
        if not isinstance(items,list):continue
        for i,p in enumerate(items):
            if not isinstance(p,dict):continue
            keys=p.get('knobs')
            if not isinstance(keys,list) or not keys or not all(isinstance(k,str) and k in plan for k in keys):continue
            if not all(isinstance(p.get(f),str) and p[f].strip() for f in ('mechanism','condition','why')):continue
            if p.get('tps') not in ('up','down'):continue
            path=p.get('metrics')
            if not isinstance(path,list) or not path:continue
            if not all(isinstance(m,list) and len(m)==2 and isinstance(m[0],str) and m[0] in signals
                       and m[0]!='tps' and m[1] in ('up','down') for m in path):continue
            if len(set(m[0] for m in path))!=len(path):continue
            key=f'{name}:{i}'
            g.add_node(key,kind='mechanism',claim=p['mechanism'],expert=name)
            for k in keys:g.add_edge(k,key,condition=p['condition'],status='hypothesis')
            prev=key
            for j,(metric,direction) in enumerate(path):
                node=f'{key}:{j}'
                g.add_node(node,kind='metric',metric=metric,reference=reference.get(metric))
                g.add_edge(prev,node,direction=direction,condition=p['condition'],status='hypothesis')
                prev=node
            g.add_edge(prev,'TPS',direction=p['tps'],why=p['why'],condition=p['condition'],status='hypothesis')
            predictions.append(p['mechanism']+' -> '+' -> '.join(k+' '+v for k,v in path)+' -> TPS '+p['tps'])
    missing=[k for k in plan if not nx.has_path(g,k,'TPS')]
    for k in missing:g.add_edge(k,'TPS',status='unexplained',direction='unknown')
    if not nx.is_directed_acyclic_graph(g):raise ValueError('cycle in impact graph')
    return dict(nodes=dict(g.nodes(data=True)),edges=list(g.edges(data=True)),unexplained=missing),predictions

def explain(ask,decision,shared,reviews,base,bounds,seen,check,reference):
    plan=decision['stage1']
    pool={k:shared['candidates'][k] for k in decision['pick']}
    signals=shared['signals_for_review']
    names=sorted(reviews)
    def explain_one(pair):
        i,name=pair
        task=dict(role='analyst',phase='impact',scope=name,assigned_knobs=sorted(plan)[i::len(names)] or sorted(plan),
            selected=plan,incumbent={k:base[k] for k in plan},bounds={k:bounds[k] for k in plan},
            clients=shared['clients'],signals=signals,transaction_budget=shared['transaction_budget'],
            candidates={k:dict(knobs=list(v['proposal']),chain=v['chain'],risk=v['risk']) for k,v in pool.items()},
            final_values_locked=locked,peer_interactions=list(dict.fromkeys(r.get('interaction','')[:180] for r in reviews.values() if r.get('proposal')==plan)))
        try:reply=ask(PROMPT+(' Final values locked. Review this final setting only, no revisions.' if locked else ''),task)
        except ModelUnavailable:return name,dict(unavailable=True)
        return name,reply if isinstance(reply,dict) else {}
    locked=False
    with ThreadPoolExecutor(max_workers=6) as workers:
        replies=dict(workers.map(explain_one,enumerate(names)))
    final=refine(plan,replies,base,seen,check)
    before=plan
    initial=replies
    if final!=plan:
        locked=True
        plan=final
        with ThreadPoolExecutor(max_workers=6) as workers:
            replies=dict(workers.map(explain_one,enumerate(names)))
        for n in replies:replies[n]['before_refinement']=initial[n]
    for n,r in replies.items():
        reviews[n]['arguments']=[]
        for a in r.get('arguments') if isinstance(r.get('arguments'),list) else []:
            try:reviews[n]['arguments'].extend(parse_review(dict(arguments=[a]),pool,signals))
            except ValueError:continue
    graph,paths=dag(final,replies,signals,reference)
    graph['reviewed_settings']=plan
    graph['refined']=final!=before
    graph['predictions_at']=plan
    decision.update(proposal=final,chain=paths)
    return graph,replies
