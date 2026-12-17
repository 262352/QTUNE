"""RIBE-inspired time-by-operator clustering and independent recommendation replay."""
import json
import math
import re
from collections import Counter
from itertools import combinations
from statistics import median
from pathlib import Path
from hard_pilot import partition, similarity

HERE=Path(__file__).resolve().parent
DIR=HERE.parents[0]/"state"/"clustering"
CLOCK=re.compile(r"actual time=([\d.e+-]+)\.\.([\d.e+-]+) rows=\S+ loops=(\d+)")
MODELS=("count","cost")
WORK={"T":"TPC-C","W":"Twitter","H":"TPC-H"}


def family(label):
    s=label.lower().replace("covering ","")
    if "rows fetched before execution" in s: return "precomputed"
    if s.startswith(("stream","limit")): return "output"
    if s.startswith(("group","aggregate")): return "aggregate"
    if s.startswith(("table scan on <","materialize")): return "temp"
    if s.startswith("sort"): return "sort"
    if s.startswith("filter"): return "filter"
    if s.startswith(("nested","hash","inner hash","left hash")): return "join"
    if s.startswith("index range"): return "range"
    if s.startswith(("table scan","index scan")): return "scan"
    if "single-row" in s: return "point"
    if "index lookup" in s: return "lookup"
    return "other"


def operator_times(tree):
    stack=[]
    timed=[]
    for line in tree.splitlines():
        if not line.lstrip().startswith("->"): continue
        depth=line.index("->")
        while stack and stack[-1][0]>=depth: stack.pop()
        m=CLOCK.search(line)
        if not m: continue
        duration=float(m[2])*int(m[3])
        if stack: stack[-1][1][2]+=duration
        node=[family(line[depth+2:].strip()),duration,0.]
        timed.append(node)
        stack.append((depth,node))
    # MySQL rounds parent times. Truncate negative self-time, track the correction.
    own=Counter()
    correction=0.
    for name,total,children in timed:
        own[name]+=max(0.,total-children)
        correction+=max(0.,children-total)
    return own,correction


def normalize(d):
    total=sum(d.values())
    return {k:v/total for k,v in d.items() if v>0}


def features(record):
    variants=[]
    for binding in record:
        runs=[operator_times(tree) for tree in binding["trees"]]
        keys=set().union(*(t.keys() for t,_ in runs))
        vec={k:median(t[k] for t,_ in runs) for k in keys}
        if "precomputed" in keys or not sum(vec.values()):
            return None
        variants.append((normalize(vec),sum(vec.values()),max(c/max(sum(t.values()),1e-9) for t,c in runs)))
    return dict(share=normalize({k:sum(d.get(k,0) for d,_,_ in variants)
                                for k in sorted(set().union(*(d for d,_,_ in variants)))}),
                ms=median(s for _,s,_ in variants),clip=max(c for _,_,c in variants))


def comparable(rows,i,j):
    def one(a,b):
        if "unknown" in a or "unknown" in b or any((k in a)!=(k in b) for k in ("write","locking")):
            return 0.
        return similarity(a,b)
    return min(one(x,y) for x in rows[i]["profiles"] for y in rows[j]["profiles"])


def compare(rows,features,i,j):
    structure=comparable(rows,i,j)
    a,b=features.get(i),features.get(j)
    if not structure or not a or not b:
        return structure
    shape=similarity(a["share"],b["share"])
    size=1/(1+abs(math.log2(a["ms"]/b["ms"])))
    return .4*structure+.4*shape+.2*size


def response(record,configs,subset=slice(None)):
    # Equal binding weight in each randomized block. Positive = faster than base.
    samples=[v["samples"][subset] for v in record]
    n=min(map(len,samples))
    if not n: return {}
    result={}
    for k in configs:
        change=[100*(1-sum(b[j][k][0] for b in samples)/sum(b[j]["base"][0] for b in samples)) for j in range(n)]
        d=median(change)
        need=math.ceil(n*.75)
        label="+" if d>=10 and sum(v>0 for v in change)>=need else (
              "-" if d<=-10 and sum(v<0 for v in change)>=need else ".")
        result[k]=dict(delta=round(d,3),signal=label,wins=sum(v>0 for v in change))
    return result


def choose(scores):
    return max((k for k in scores if scores[k]["signal"]=="+"),key=lambda k:scores[k]["delta"],default="base")


def evaluate(groups,train,test):
    cases=[]
    for rep,members in groups.items():
        if rep not in train: continue
        k=choose(train[rep])
        for q in members:
            if q not in test or q==rep: continue
            cases.append((rep,q,k,test[q][k]["delta"],test[q][k]["signal"]))
    active=[c for c in cases if c[2]!="base"]
    return dict(other_members=len(cases),transfers=len(active),gains=sum(c[-1]=="+" for c in active),
                losses=sum(c[-1]=="-" for c in active),actions=active)


def pairset(groups):
    return {p for g in groups.values() for p in combinations(sorted(g),2)}


def run():
    data,repeat,verify=[json.loads((DIR/f).read_text()) for f in ("serial.json","repeat.json","verify.json")]
    rows=json.loads((DIR/"roles.json").read_text())
    assert data["settings"]==repeat["settings"]==verify["settings"]
    assert repeat["configs"]==verify["configs"] and data["rows"].keys()==repeat["rows"].keys()==verify["rows"].keys()
    for run in (data,repeat,verify):
        for key,items in run["rows"].items():
            assert len(items)==rows[key]["samples"] and all(len(v["samples"])==run["repeats"] for v in items),key
            for v in items:
                assert len({x[1] for b in v["samples"] for x in b.values()})==1,key
    a,b=[{k:features(r) for k,r in d["rows"].items()} for d in (data,repeat)]
    train,test=[{k:response(r,d["configs"]) for k,r in d["rows"].items()} for d in (repeat,verify)]
    def latencies(run,k):
        if k not in run["rows"]: return None
        return {c:round(median(sum(v["samples"][j][c][0] for v in run["rows"][k])/len(run["rows"][k])
                    for j in range(run["repeats"])),6) for c in run["configs"]}
    report=dict(rows={},workloads={},config=repeat["configs"],n=data["repeats"],
                times=[data["seconds"],repeat["seconds"],verify["seconds"]],version=data["settings"][0],
                bindings=sum(map(len,data["rows"].values())))
    for k in rows:
        report["rows"][k]=dict(profile=rows[k]["profiles"],cost=a.get(k),training=train.get(k),test=test.get(k),
                              latency=[latencies(d,k) for d in (repeat,verify)],
                              choose=choose(train[k]) if k in train else None)
    for prefix,name in WORK.items():
        batch={k:r for k,r in rows.items() if k.startswith(prefix)}
        def fit(feature,t=.5):
            return partition(batch,t,metric=lambda i,j:compare(batch,feature,i,j))
        raw=partition(batch)
        cost=fit(a)
        alt=fit(b)
        matched=partition(batch,1e-8,metric=lambda i,j:compare(batch,a,i,j),stop_at=len(raw))
        def disagreement(g):
            pairs=[(i,j) for i,j in pairset(g) if i in test and j in test]
            return dict(pairs=len(pairs),different=sum(any(test[i][k]["signal"]!=test[j][k]["signal"]
                          for k in test[i]) for i,j in pairs))
        p,q=pairset(cost),pairset(alt)
        score=len(p&q)/max(1,len(p|q))
        z=report["workloads"][name]=dict(count=raw,cost=cost,rerun=alt,matched=matched,
            disagreement={m:disagreement(g) for m,g in (("count",raw),("cost",cost),("matched",matched))},
            stability=round(score,3),sweep={str(t):len(fit(a,t)) for t in (.4,.5,.6,.7)},
            validation={m:evaluate(g,train,test) for m,g in zip(MODELS,(raw,cost))})
        print(name,len(raw),z["sweep"],z["stability"],z["validation"])
        for rep,group in cost.items():
            print(rep,",".join(group))
    (DIR/"cost-results.json").write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
    print("bindings",report["bindings"],"measured",len(train),"costs",sum(bool(x) for x in a.values()))


if __name__=="__main__":
    run()
