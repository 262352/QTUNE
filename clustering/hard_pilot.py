"""Offline hard partitions of the saved operator profiles, no model or DB calls."""
import json
from itertools import combinations
from pathlib import Path


def similarity(a,b):
    keys=set(a)|set(b)
    return sum(min(a.get(k,0),b.get(k,0)) for k in keys)/max(
        1,sum(max(a.get(k,0),b.get(k,0)) for k in keys))


def partition(rows,threshold=.5,guard=True,metric=None,stop_at=1):
    if not 0<threshold<=1:
        raise ValueError("threshold must be in (0,1]")
    def score(i,j):
        # Conservative across distinct observed plans of the same template.
        if i==j:
            return 1.
        if metric:
            return metric(i,j)
        def compare(a,b):
            if "unknown" in a or "unknown" in b:
                return 0.
            if guard and any((k in a)!=(k in b) for k in ("write","locking")):
                return 0.
            return similarity(a,b)
        return min(compare(a,b) for a in rows[i]["profiles"] for b in rows[j]["profiles"])
    pair={(i,j):score(i,j) for i in rows for j in rows}
    parts=[(i,) for i in sorted(rows)]
    while len(parts)>max(1,stop_at):
        s,x,y=min((-min(pair[i,j] for i in a for j in b),a,b) for a,b in combinations(parts,2))
        if -s<threshold:
            break
        parts.remove(x)
        parts.remove(y)
        parts.append(tuple(sorted(x+y)))
        parts.sort()
    assert sorted(i for group in parts for i in group)==sorted(rows)
    return {min(g,key=lambda i:(-sum(pair[i,j] for j in g),i)):list(g) for g in parts}


if __name__=="__main__":
    path=Path(__file__).resolve().parent
    rows=json.loads((path.parent/"state/clustering/roles.json").read_text())
    out={}
    for prefix,name in zip("TWH",("TPC-C","Twitter","TPC-H")):
        batch={k:v for k,v in rows.items() if k.startswith(prefix)}
        out[name]={str(t):partition(batch,t) for t in [.4,.5,.6,.7,1.]}
        print(name,[len(g) for g in out[name].values()],out[name]["0.5"])
        print("unguarded",partition(batch,guard=False))
    (path/"hard-example.json").write_text(json.dumps(out,indent=2)+"\n")
