"""Overlapping execution roles. No LLM, trained weights, schema names or workload-specific branches."""
import json
import re
from collections import Counter, defaultdict
from pathlib import Path

DIR=Path(__file__).resolve().parents[1]/"state"/"clustering"


def signature(plan,sql):
    # SQL supplies DML, explicit locking and scalar aggregate hints missed by MySQL JSON.
    text=re.sub(r"(?s)/\*.*?\*/|'(?:''|[^'])*'|"+r'"[^"]*"|'+r'--[^\n]*',' ',sql.lower()).strip()
    tags=Counter()
    if re.match(r"(replace|insert|update|delete)\b",text):
        tags["write"]=1
    if re.search(r"\bfor\s+(share|update)\b|\block in share mode\b",text):
        tags["locking"]=1
    if re.search(r"\b(count|sum|avg|min|max|group_concat|stddev|variance)\s*\(",text):
        tags["aggregate"]=1
    if re.search(r"\bover\s*\(",text):
        tags["window"]=1
    def visit(node):
        if isinstance(node,list):
            for child in node:
                visit(child)
        if not isinstance(node,dict):
            return
        if "access_type" in node and not node.get("insert"):
            access=node["access_type"].lower()
            if access in ("const","system","eq_ref","unique_subquery"):
                tags["point"]+=1
            elif access in ("ref","ref_or_null","index_subquery"):
                tags["lookup"]+=1
            elif access in ("range","index_merge"):
                tags["range"]+=1
            elif access in ("all","index") and not node.get("table_name","").startswith("<"):
                tags["scan"]+=1
            elif access not in ("all","index"):
                tags["unknown"]+=1
        if len(node.get("nested_loop",[]))>1:
            tags["join"]+=len(node["nested_loop"])-1
        if node.get("using_filesort"):
            tags["sort"]+=1
        if "grouping_operation" in node or "duplicates_removal" in node:
            tags["group_or_dedup"]+=1
        if node.get("using_temporary_table") or "materialized_from_subquery" in node:
            tags["temp"]+=1
        if "windowing" in node:
            tags["window"]=1
        for v in node.values():
            visit(v)
    visit(plan)
    if tags.pop("group_or_dedup",0):
        tags["aggregate"]=1
    return dict(tags) or {"unknown":1}


def classify(items):
    variants=defaultdict(list)
    for entry in items:
        variants[entry["id"]].append(signature(entry["plan"],entry["sql"]))
    return {key:dict(samples=len(runs),profiles=[dict(t) for t in sorted(set(tuple(sorted(r.items())) for r in runs))],
                     membership={k:round(v/len(runs),4)
            for k,v in sorted(Counter(t for tags in runs for t in tags).items())})
            for key,runs in variants.items()}


if __name__=="__main__":
    data=json.loads((DIR/"portfolio.json").read_text())
    results=classify(data["items"])
    (DIR/"roles.json").write_text(json.dumps(results,indent=2,sort_keys=True)+"\n")
    for key in ("T","W","H"):
        cases=[v for i,v in results.items() if i.startswith(key)]
        print(key,"signatures",len({tuple(d["membership"]) for d in cases}),
              "with counts",len({json.dumps(d["profiles"]) for d in cases}),
              "varying",sum(len(d["profiles"])>1 for d in cases))
        batch={i:v["membership"] for i,v in results.items() if i.startswith(key)}
        print(key,len(batch),Counter(t for tags in batch.values() for t in tags),
              "mixed",sum(len(t)>1 for t in batch.values()))
        for i,t in batch.items():
            print(i,",".join(t),[v for v in t.values() if v<1])
