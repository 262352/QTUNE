"""Compare access paths of the public TPC-H queries flagged in paired timing."""
import json
import os
from measure_cost import statements, pymysql, CONFIGS, DIR, save

def tables(p):
    if isinstance(p,list):
        for x in p:
            yield from tables(x)
    if isinstance(p,dict):
        if "table_name" in p:
            yield [p["table_name"].removeprefix("qt_h_"),p.get("access_type"),p.get("key"),p.get("rows_examined_per_scan")]
        for x in p.values():
            yield from tables(x)

if __name__=="__main__":
    fixture,rows,_=statements()
    con=pymysql.connect(unix_socket=os.getenv("QTUNE_SOCKET","/var/run/mysqld/mysqld.sock"),
                         user=os.getenv("QTUNE_USER","root"),db="tpcc",autocommit=True,
                         read_default_file=os.getenv("QTUNE_MY_CNF"),read_timeout=40)
    tests={"depth":"optimizer_search_depth=1","fanout":"optimizer_switch='condition_fanout_filter=off'"}
    out={}
    with con,con.cursor() as cur:
        for stmt in fixture:
            cur.execute(stmt)
        cur.execute("SET @orig=@@optimizer_switch, @dep=@@optimizer_search_depth")
        for i in ("H06","H12","H07","H08","H14"):
            choice="fanout" if i in ("H06","H12") else "depth"
            out[i]={}
            for tag in ("base",choice):
                if tag!="base":
                    cur.execute("SET SESSION "+tests[tag])
                cur.execute("EXPLAIN FORMAT=JSON "+rows[i][0])
                out[i][tag]=list(tables(json.loads(cur.fetchone()[0])))
                cur.execute("SET SESSION optimizer_switch=@orig, SESSION optimizer_search_depth=@dep")
            print(i,out[i])
    save(DIR/"access-delta.json",out)
