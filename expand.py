"""Optional independent frozen v2. Only public templates, no extra benchmark executions."""
import hashlib
import json
import os
import re
from alignment import train
from core import SRC, STATE, KNOBS, public_templates, save, signature
from core import ask

V2=STATE/"alignment-v2.pt"


def extra():
    job=SRC/"KnobsTuningEA/autotune/job_query/queries-mysql-new"
    for path in sorted(job.glob("*.sql")):
        for q in path.read_text().split(";"):
            if re.match(r"(?is)^\s*select\s+min\s*\(",q):
                yield "JOB",q
    root=SRC/"BenchBase/src/main/java/com/oltpbenchmark/benchmarks"
    for name in ["smallbank","tatp","voter","twitter","wikipedia","ycsb","epinions"]:
        for path in sorted((root/name).rglob("*.java")):
            for body in re.findall(r"new SQLStmt\((.*?)\);",path.read_text(),re.S):
                parts=re.findall(r'"([^"]*)"|TABLENAME_(\w+)',body)
                q="".join(a or b for a,b in parts).strip()
                if re.match(r"(?i)^(select|update|insert|delete) ",q) and "%s" not in q and "?" in q:
                    yield name,q


def corpus():
    rows=public_templates()
    seen={signature(r["sql"]) for r in rows}
    for source,q in extra():
        q=re.sub(r"'[^']*'|\b\d+\b","?"," ".join(q.lower().split()))
        if signature(q) not in seen:
            seen.add(signature(q))
            rows.append(dict(id=hashlib.sha256(q.encode()).hexdigest()[:12],sql=q,source=source))
    return rows


def provider(_):
    rows=corpus()
    if len(rows)<60:
        raise RuntimeError("Fetch pinned source material before expanding")
    labels={}
    # Reuse cached labels for public templates.
    for p in sorted((STATE/"labels").glob("*.json")):
        labels.update(json.loads(p.read_text()))
    pending=[r for r in rows if r["id"] not in labels]
    model=os.getenv("QTUNE_MODEL","configured DeepSeek")
    if pending:
        from concurrent.futures import ThreadPoolExecutor
        cache=STATE/"labels"
        cache.mkdir(exist_ok=True)
        def label(batch):
            for _ in range(2):
                response=ask('For each numbered SQL choose one to three potentially relevant knob indices. '
                    'Use integer indices from the catalog. Return a JSON object like {"0":[0,2],"1":[4]} '
                    'with one key per query, no additional keys. This is structural weak supervision.',
                    {"queries":dict(enumerate(r["sql"] for r in batch)),"catalog":dict(enumerate(KNOBS))})
                result={}
                for j,r in enumerate(batch):
                    values=response.get(str(j),[])
                    if isinstance(values,list) and 1<=len(values)<=3 and all(
                            type(v)==int and 0<=v<len(KNOBS) for v in values):
                        result[r["id"]]=sorted({KNOBS[v] for v in values})
                if len(result)==len(batch):
                    key=hashlib.sha256(json.dumps([model,list(result),KNOBS]).encode()).hexdigest()
                    save(cache/("extra-"+key+".json"),result)
                    return result
            raise ValueError("Invalid public labels")
        with ThreadPoolExecutor(max_workers=3) as pool:
            for result in pool.map(label,[pending[i:i+6] for i in range(0,len(pending),6)]):
                labels.update(result)
    save(STATE/"v2-corpus.json",dict(rows=rows,labels={r["id"]:labels[r["id"]] for r in rows},model=model))
    return rows,labels


if __name__=="__main__":
    train(model=V2,provider=provider)
