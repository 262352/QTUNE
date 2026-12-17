"""Reproducible three-workload MySQL 8 plan inputs, using only pinned templates."""
import json
import os
import re
import subprocess
from probe import PIN, SRC, DIR, templates, twitter_fixture, bind, save

GPT = "89401e61925c173f283cc283c847fb0943efdb37"


def source(path,repo="BenchBase",ref=PIN):
    return subprocess.check_output(["git","--no-replace-objects","-C",str(SRC/repo),
                                    "show",ref+":"+path], text=True)


def tpch():
    path="src/main/resources/benchmarks/tpch/"
    ddl=source(path+"ddl-mysql.sql")
    indexes=source(path+"postload-mysql.sql")
    tables=dict(re.findall(r"CREATE TABLE (\w+) \((.*?)\);",ddl,re.S))
    if len(tables)!=8:
        raise ValueError("unexpected schema")
    stmts=[]
    counts={}
    queries={}
    for i in range(1,23):
        q=source(f"sql/tpch/Q{i}.sql","GPTuner",GPT).strip().rstrip(";")
        if i==15:
            view,body,_=q.split(";")
            sub=view.split(" as",1)[1].replace("l_suppkey,", "l_suppkey as supplier_no,",1)
            sub=sub.replace("sum(l_extendedprice * (1 - l_discount))","sum(l_extendedprice * (1 - l_discount)) as total_revenue")
            q=body.strip().replace("revenue0","("+sub+") as revenue0")
        if ";" in q or not q.lower().startswith(("select","with")):
            raise ValueError(i)
        if i in (8,9):
            q=q.replace("as nation","as country_name").replace("when nation =","when country_name =")
            if i==9:
                q=q.replace("nation,","country_name,")
        queries[f"H{i:02}"]=q
    for name,body in tables.items():
        base="qt_h_"+name
        cols=", ".join(line.strip().rstrip(",") for line in body.splitlines()
                       if line.strip() and "FOREIGN KEY" not in line)
        for idx,fields in re.findall("CREATE (?:UNIQUE )?INDEX (\\w+) ON "+name+r" (\([^;]*\));",indexes):
            cols+=", INDEX "+idx+" "+fields
        stmts.append("CREATE TEMPORARY TABLE "+base+" ("+cols+") ENGINE=InnoDB")
        data=source("data/tpch-sf0.01/"+name+".tbl").splitlines()
        counts[name]=len(data)
        for pos in range(0,len(data),300):
            rows=[]
            for row in data[pos:pos+300]:
                fields=row.removesuffix("|").split("|")
                rows.append("("+",".join("'"+s.replace("\\","\\\\").replace("'","''")+"'" for s in fields)+")")
            stmts.append("INSERT INTO "+base+" VALUES "+",".join(rows))
        # MySQL cannot reopen one temporary table for separate aliases in a statement.
        maxcopies=1
        for k,q in queries.items():
            j=0
            def alias(m):
                nonlocal j
                j+=1
                return base if j==1 else base+str(j)
            queries[k]=re.sub(r"\b"+name+r"\b",alias,q)
            maxcopies=max(maxcopies,j)
        for i in range(2,maxcopies+1):
            stmts.extend([f"CREATE TEMPORARY TABLE {base}{i} LIKE {base}",
                          f"INSERT INTO {base}{i} SELECT * FROM {base}"])
    return stmts,queries,counts


def explain():
    fixture,h,counts=tpch()
    sets=templates()
    stmts=["SELECT VERSION()"]+twitter_fixture()+fixture
    items=[]
    for name,letter in [("tpcc","T"),("twitter","W"),("tpch","H")]:
        rows=sets[name] if name in sets else [dict(sql=q) for q in h.values()]
        for j,r in enumerate(rows,1):
            q=r["sql"]
            binds=list(dict.fromkeys(bind(q,i) for i in (1,7,31))) if name!="tpch" else [q]
            for n,sql in enumerate(binds):
                if ";" in sql or "?" in sql:
                    raise ValueError(sql)
                stmts.append("EXPLAIN FORMAT=JSON "+sql)
                items.append(dict(id=f"{letter}{j:02}",variant=n,sql=q))
    args=["mysql"]
    if os.getenv("QTUNE_MY_CNF"):
        args+=["--defaults-extra-file="+os.environ["QTUNE_MY_CNF"]]
    raw=subprocess.check_output(args+["-NB","--raw","tpcc"],input=";\n".join(stmts)+";\n",
                                text=True,timeout=120)
    version,raw=raw.split("\n",1)
    decoder=json.JSONDecoder()
    pos=0
    for r in items:
        while raw[pos].isspace():
            pos+=1
        r["plan"],pos=decoder.raw_decode(raw,pos)
    if raw[pos:].strip():
        raise ValueError("plan count")
    save(DIR/"portfolio.json",dict(version=version,counts=counts,items=items))
    print(version,counts,len(items))


if __name__=="__main__":
    explain()
