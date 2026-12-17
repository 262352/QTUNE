"""Offline cached edge experiment. No API client or online training."""
import argparse
import json
from collections import defaultdict
from pathlib import Path

HERE=Path(__file__).resolve().parent
STATE=HERE.parent/"state"
LOCAL={"sort_buffer_size","join_buffer_size","tmp_table_size","read_buffer_size"}


def jaccard(x,y):
    keys=set(x)|set(y)
    return sum(min(x.get(k,0),y.get(k,0)) for k in keys)/sum(max(x.get(k,0),y.get(k,0)) for k in keys)


def groups(edges,threshold=.6):
    """Merge knob columns by complete linkage. Overlap allowed on query side."""
    if not 0<threshold<=1:
        raise ValueError("invalid threshold")
    columns=defaultdict(dict)
    for q,row in edges.items():
        for knob,weight in row.items():
            if weight>0:
                columns[knob][q]=weight
    parts=[(k,) for k in sorted(columns)]
    while len(parts)>1:
        score,a,b=max((min(jaccard(columns[x],columns[y]) for x in u for y in v),u,v)
                      for j,u in enumerate(parts) for v in parts[j+1:])
        if score<threshold:
            break
        parts.remove(a)
        parts.remove(b)
        parts.append(tuple(sorted(a+b)))
    clusters=[]
    for keys in sorted(parts):
        weights={q:max(row.get(k,0) for k in keys) for q,row in edges.items()}
        clusters.append(dict(knobs=list(keys),members={q:v for q,v in weights.items() if v}))
    sums={q:sum(g["members"].get(q,0) for g in clusters) for q in edges}
    for g in clusters:
        g["members"]={q:round(v/sums[q],4) for q,v in g["members"].items()}
    return dict(clusters=clusters,unassigned=[q for q in edges if not sums[q]],
                covered=sum(bool(x) for x in sums.values()),
                overlapping=sum(sum(q in g["members"] for g in clusters)>1 for q in edges),
                shared_groups=sum(len(g["members"])>=2 for g in clusters))


def supported(v):
    flags=set(v["flags"])
    keys=set()
    if "using_filesort" in flags:
        keys.add("sort_buffer_size")
    if "using_join_buffer" in flags:
        keys.add("join_buffer_size")
    if "using_temporary_table" in flags:
        keys.add("tmp_table_size")
    # An ALL access alone does not establish applicability of read_buffer_size.
    return keys


def access(r):
    if not r["sql"].startswith("select"):
        return "write"
    if "for update" in r["sql"]:
        return "locking read"
    tables=r["variants"][0]["tables"]
    if len(tables)>1:
        return "join"
    if not tables:
        return "unknown"
    return {"const":"point","eq_ref":"point","ref":"indexed lookup",
            "range":"range","ALL":"scan","index":"index scan"}.get(tables[0].get("access_type"),"unknown")


def build(data,labels,threshold=.6):
    results={}
    for name,rows in data["sets"].items():
        raw={}
        local={}
        verified={}
        demand={}
        items={}
        for r in rows:
            q=r["qid"]
            raw[q]=dict.fromkeys(labels[r["id"]],1)
            local[q]={k:1 for k in raw[q] if k in LOCAL}
            variants=r["variants"]
            counts=defaultdict(int)
            for v in variants:
                for k in supported(v)&set(local[q]):
                    counts[k]+=1
                for switch in v["switch_changes"]:
                    counts["optimizer_switch:"+switch]+=1
            verified[q]={k:n/len(variants) for k,n in counts.items()}
            demand[q]={access(r):1}
            items[q]=dict(sql=r["sql"],raw=list(raw[q]),local=list(local[q]),verified=verified[q],
                          access=access(r),bindings=len(variants),
                          plans=[dict(tables=[(t.get("access_type"),t.get("key")) for t in v["tables"]],
                                      flags=v["flags"],changes=v["switch_changes"]) for v in variants])
        modes={"raw":raw,"local":local,"plan":verified,"access":demand}
        results[name]=dict(queries=items,modes={m:groups(x,threshold) for m,x in modes.items()},
            sensitivity={str(t):{m:groups(x,t)["shared_groups"] for m,x in modes.items()} for t in (.4,.6,.8)})
    return dict(mysql=data["version"],explain_count=data["explain_count"],switches=data["switches"],
                threshold=threshold,workloads=results)


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--threshold",type=float,default=.6)
    p.add_argument("--plans",type=Path,default=STATE/"clustering/plans.json")
    p.add_argument("--labels",type=Path,default=STATE/"v2-corpus.json")
    p.add_argument("--out",type=Path,default=STATE/"clustering/results.json")
    a=p.parse_args()
    result=build(json.loads(a.plans.read_text()),json.loads(a.labels.read_text())["labels"],a.threshold)
    a.out.parent.mkdir(exist_ok=True,parents=True)
    a.out.write_text(json.dumps(result,indent=2,sort_keys=True)+"\n")
    for name,d in result["workloads"].items():
        for mode,g in d["modes"].items():
            print(name,mode,"covered",g["covered"],"overlap",g["overlapping"],
                  "groups",[(c["knobs"],len(c["members"])) for c in g["clusters"]])
        print("shared groups",d["sensitivity"])
