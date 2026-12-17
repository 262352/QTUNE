"""MySQL EXPLAIN only on pinned public statements. Twitter uses session-temporary fixtures."""
import hashlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from core import STATE, SRC, public_templates, save
from estimates import summarize

PIN = "33c00473807ebd49304d114a6d769d2d2b2bbb34"
DIR = STATE / "clustering"
DIR.mkdir(exist_ok=True)
SWITCHES = ["prefer_ordering_index=off", "index_condition_pushdown=off",
            "index_merge=off", "block_nested_loop=off", "use_index_extensions=off",
            "mrr=on,mrr_cost_based=off", "condition_fanout_filter=off"]
# Original v2 input -> BenchBase's actual MySQL SQL after Java constant expansion.
TWITTER = [
    ("select f2 from followers where f1 = ? limit", "select f2 from followers where f1 = ? limit 20"),
    ("select uid, name from user where uid in (??)", "select uid, name from user_profiles where uid in (??)"),
    ("select * from tweets where id = ?", None),
    ("select f2 from follows where f1 = ? limit", "select f2 from follows where f1 = ? limit 20"),
    ("select * from tweets where uid in (??)", None),
    ("select * from tweets where uid = ? limit", "select * from tweets where uid = ? limit 10"),
    ("insert into added_tweets (uid,text,createdate) values (?, ?, ?)", None),
]


def templates():
    result={"tpcc":public_templates(),"twitter":[]}
    for old,new in TWITTER:
        key=hashlib.sha256(old.encode()).hexdigest()[:12]
        result["twitter"].append(dict(id=key,sql=(new or old).replace("??",",".join(["?"]*20))))
    return result


def twitter_fixture():
    ddl=subprocess.check_output(["git","--no-replace-objects","-C",str(SRC/"BenchBase"),"show",
        PIN+":src/main/resources/benchmarks/twitter/ddl-mysql.sql"],text=True)
    stmts=[]
    # Copy only CREATE TABLE and index definitions. MySQL temporary tables do not support FKs.
    for name,body in re.findall(r"CREATE TABLE (\w+) \((.*?)\);",ddl,re.S):
        lines=[line for line in body.splitlines() if "FOREIGN KEY" not in line]
        indexes=re.findall(r"CREATE INDEX (\w+) ON "+name+r" (\([^;]+\));",ddl)
        stmts.append("CREATE TEMPORARY TABLE "+name+" ("+"\n".join(lines)+
                     "".join(", INDEX "+i+" "+cols for i,cols in indexes)+") ENGINE=InnoDB")
    if len(stmts)!=5:
        raise ValueError("Unexpected BenchBase DDL")
    # Deterministic synthetic distribution, not a Twitter trace.
    for offset in range(0,20000,500):
        ids=range(offset+1,offset+501)
        if offset==0:
            stmts.append("INSERT INTO user_profiles(uid,name) VALUES "+",".join(f"({i},'u{i}')" for i in ids))
        stmts.append("INSERT INTO tweets(id,uid,text) VALUES "+
                     ",".join(f"({i},{(i-1)%500+1},'test')" for i in ids))
    for name in ("followers","follows"):
        stmts.append("INSERT INTO "+name+" VALUES "+",".join(
            f"({i},{(i+j)%500+1})" for i in range(1,501) for j in range(20)))
    return stmts


def bind(q,i):
    if q.startswith("insert into added_tweets"):
        return q.split("values")[0]+f"values ({i},'test','2025-01-01')"
    if " in (" in q:
        return q.split(" in (")[0]+" in ("+",".join(map(str,range(i,i+20)))+")"
    # Representative constants, not observed values. Keep location keys at 1.
    q=q.replace("c_last = ?", "c_last = '"+{1:"BARBARBAR",7:"BARBARANTI",31:"BARPRIBAR"}[i]+"'").replace("ol_o_id < ?",f"ol_o_id < {3001-i}")
    q=q.replace("ol_o_id >= ?",f"ol_o_id >= {2981-i}").replace("s_quantity < ?","s_quantity < 15")
    q=re.sub(r"\b([a-z]+_(?:w|d)_id|w_id|d_id) = \?",r"\1 = 1",q)
    return q.replace("?",str(i))


def physical(p):
    # Ignore cost and cardinality fluctuations. Include access, key, sort and join strategy.
    fields=("access_type","key","using_join_buffer","using_temporary_table","using_filesort",
            "using_MRR","index_condition","using_index","table_name","backward_index_scan")
    def walk(o):
        if isinstance(o,list):
            for x in o:
                yield from walk(x)
        elif isinstance(o,dict):
            for k,v in o.items():
                if k in fields:
                    yield (k,True if k=="index_condition" else v)
                yield from walk(v)
    return list(walk(p))


def run():
    sets=templates()
    args=["mysql"]
    if os.getenv("QTUNE_MY_CNF"):
        args.append("--defaults-extra-file="+os.environ["QTUNE_MY_CNF"])
    args+=["--batch","--skip-column-names","--raw","tpcc"]
    stmts=["SELECT VERSION()"]+twitter_fixture()
    jobs=[]
    for name,rows in sets.items():
        for j,r in enumerate(rows,1):
            r["qid"]=name[0].upper()+str(j).zfill(2) if name=="tpcc" else "W%02d"%j
            r["variants"]=[]
            for i in (1,7,31):
                query=bind(r["sql"],i)
                if ";" in query or "?" in query:
                    raise ValueError(query)
                if not any(v["binding"]==query for v in r["variants"]):
                    v={"binding":query,"switch_changes":[]}
                    r["variants"].append(v)
                    for switch in [""]+(SWITCHES if query.startswith("select") else []):
                        if switch:
                            stmts.append("SET SESSION optimizer_switch='"+switch+"'")
                        stmts.append("EXPLAIN FORMAT=JSON "+query)
                        jobs.append((v,switch))
                        if switch:
                            stmts.append("SET SESSION optimizer_switch=@qtune_original")
    stmts.insert(1,"SET @qtune_original=@@session.optimizer_switch")
    raw=subprocess.check_output(args,input=";\n".join(stmts)+";\n",text=True,timeout=120)
    version,raw=raw.split("\n",1)
    decoder=json.JSONDecoder()
    offset=0
    for v,switch in jobs:
        while raw[offset].isspace():
            offset+=1
        p,offset=decoder.raw_decode(raw,offset)
        if not switch:
            v.update(summarize(p),physical=physical(p))
        elif physical(p)!=v["physical"]:
            v["switch_changes"].append(switch)
    if raw[offset:].strip():
        raise ValueError("Unexpected MySQL output")
    save(DIR/"plans.json",dict(version=version,sets=sets,explain_count=len(jobs),switches=SWITCHES))
    print(version,len(jobs),"EXPLAIN calls")
    for name,rows in sets.items():
        for r in rows:
            v=r["variants"][0]
            print(r["qid"],[(t.get("table_name"),t.get("access_type")) for t in v["tables"]],
                  v["flags"],sorted({s for x in r["variants"] for s in x["switch_changes"]}))


if __name__=="__main__":
    run()
