"""Plan evidence only. No user SQL interpolation or EXPLAIN ANALYZE."""
import json
import os
import re
import subprocess
from core import public_templates, signature, workload


def summarize(plan):
    tables=[]
    flags=set()
    def visit(obj):
        if isinstance(obj,list):
            for item in obj:
                visit(item)
        if isinstance(obj,dict):
            if "table_name" in obj:
                tables.append({k:obj[k] for k in ("table_name","access_type","key",
                    "rows_examined_per_scan","rows_produced_per_join","filtered") if k in obj})
            for k,v in obj.items():
                if k in ("using_filesort","using_temporary_table","using_join_buffer") and v:
                    flags.add(k)
                visit(v)
    visit(plan)
    cost=plan["query_block"].get("cost_info",{}).get("query_cost")
    return dict(optimizer_cost=float(cost) if cost is not None else None,tables=tables,flags=sorted(flags))


def explain(rows, session=None):
    from resources import SESSION
    session=session or {}
    if any(k not in SESSION or type(v)!=int or v<0 for k,v in session.items()):
        raise ValueError("Invalid session override")
    args=["mysql"]
    if os.getenv("QTUNE_MY_CNF"):
        args.append("--defaults-extra-file="+os.environ["QTUNE_MY_CNF"])
    prefix="".join("SET SESSION %s=%d;"%(k,v) for k,v in session.items())
    result={}
    templates={signature(t["sql"]):t["sql"] for t in public_templates()}
    for r in rows:
        # Only reconstruct pinned public benchmark SELECTs. Never execute the received digest.
        q=templates.get(signature(r["sql"]),"")
        if not q.startswith("select ") or any(x in q for x in (";","--","/*","\\"," into ")):
            continue
        stmt=prefix+"EXPLAIN FORMAT=JSON "+q.replace("?","1")
        run=subprocess.run(args+["--raw","-N","-B","tpcc","-e",stmt],capture_output=True,text=True,timeout=15)
        if not run.returncode:
            result[r["id"]]=summarize(json.loads(run.stdout))
    return dict(kind="estimate_only",placeholder=1,session=session,plans=result,
                uncovered=[r["id"] for r in rows if r["id"] not in result])


if __name__=="__main__":
    import argparse
    from council import check
    from resources import snapshot
    parser=argparse.ArgumentParser()
    parser.add_argument("--session",type=json.loads,default={})
    args=parser.parse_args()
    rows=workload()
    baseline=explain(rows)
    if args.session:
        check(snapshot(),args.session)
        candidate=explain(rows,args.session)
        changed=[i for i,p in candidate["plans"].items() if i in baseline["plans"] and p!=baseline["plans"][i]]
        print(json.dumps(dict(baseline=baseline,candidate=candidate,changed=changed),indent=2))
    else:
        print(json.dumps(baseline,indent=2))
