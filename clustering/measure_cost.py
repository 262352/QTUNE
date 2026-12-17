"""Isolated serial measurement, fixed public statements, no user SQL or global SET."""
import os
import random
import sys
import re
import time
from probe import DIR, templates, twitter_fixture, bind, save
from portfolio import tpch
sys.path.insert(0,str(DIR/"deps"))
import pymysql

N=9
CONFIGS={"base":"","sort":"sort_buffer_size=1048576","join":"join_buffer_size=1048576",
         "icp":"optimizer_switch='index_condition_pushdown=off'",
         "mrr":"optimizer_switch='mrr=on,mrr_cost_based=off'"}
RESET=("SET SESSION sort_buffer_size=@qsort, SESSION join_buffer_size=@qjoin, "
       "SESSION optimizer_switch=@qopt")


def statements():
    fixtures,h,counts=tpch()
    sets=templates()
    rows={}
    for t,name in [("T","tpcc"),("W","twitter"),("H","tpch")]:
        texts=list(h.values()) if t=="H" else [r["sql"] for r in sets[name]]
        for n,q in enumerate(texts,1):
            variants=[q] if t=="H" else list(dict.fromkeys(bind(q,x) for x in [1,7,31]))
            if any(";" in v or "?" in v for v in variants):
                raise ValueError("unbound template")
            if re.match(r"^select\b",q,re.I) and not re.search(r"\b(for update|for share|into|lock in share mode)\b",q,re.I):
                rows[f"{t}{n:02}"]=variants
    return twitter_fixture()+fixtures,rows,counts


def run(recheck=False,verify=False):
    global RESET
    if recheck:
        CONFIGS.update(depth="optimizer_search_depth=1",fanout="optimizer_switch='condition_fanout_filter=off'")
        RESET+=", SESSION optimizer_search_depth=@qdepth"
    fixture,rows,counts=statements()
    conn=pymysql.connect(unix_socket=os.getenv("QTUNE_SOCKET","/var/run/mysqld/mysqld.sock"),
                         user=os.getenv("QTUNE_USER","root"),db="tpcc",autocommit=True,
                         read_default_file=os.getenv("QTUNE_MY_CNF"),read_timeout=40)
    rng=random.Random(20261214+int(recheck)+int(verify))
    start=time.monotonic()
    data=dict(repeats=N,configs=CONFIGS,counts=counts,rows={})
    with conn,conn.cursor() as cur:
        def one(query):
            cur.execute(query)
            return cur.fetchone()
        data["settings"]=one("SELECT version(),@@sort_buffer_size,@@join_buffer_size,@@optimizer_switch")
        cur.execute("SET @qsort=@@sort_buffer_size,@qjoin=@@join_buffer_size,@qdepth=@@optimizer_search_depth,@qopt=@@optimizer_switch")
        cur.execute("SET SESSION max_execution_time=3500")
        for stmt in fixture:
            cur.execute(stmt)
        readtime=("SELECT EVENT_NAME, TIMER_WAIT, ROWS_SENT, ROWS_EXAMINED, SORT_MERGE_PASSES, "
                  "CREATED_TMP_DISK_TABLES FROM performance_schema.events_statements_history "
                  "WHERE thread_id=PS_CURRENT_THREAD_ID() ORDER BY event_id DESC LIMIT 1")
        for qid,queries in rows.items():
            record=data["rows"][qid]=[]
            for q in queries:
                row=dict(trees=[],samples=[])
                record.append(row)
                try:
                    cur.execute(RESET)
                    for _ in range(3):
                        row["trees"].append(one("EXPLAIN ANALYZE "+q)[0])
                    for n in range(N+1):
                        which=list(CONFIGS)
                        rng.shuffle(which)
                        block={}
                        for name in which:
                            cur.execute(RESET)
                            if CONFIGS[name]:
                                cur.execute("SET SESSION "+CONFIGS[name])
                            cur.execute(q)
                            cur.fetchall()
                            event,ps,sent,examined,merges,disk=one(readtime)
                            if event!="statement/sql/select" or not ps:
                                raise ValueError((event,ps))
                            block[name]=[ps/1e9,sent,examined,merges,disk]
                        if n:
                            row["samples"].append(block)
                except pymysql.MySQLError as ex:
                    row["error"]=ex.args[0]
                    print(qid,"MySQL error",ex.args[0],flush=True)
                    break
            data["seconds"]=round(time.monotonic()-start,2)
            print(qid,len(record),data["seconds"],flush=True)
            save(DIR/("verify.json" if verify else "repeat.json" if recheck else "serial.json"),data)
        cur.execute(RESET)


if __name__=="__main__":
    run("--repeat" in sys.argv or "--verify" in sys.argv,"--verify" in sys.argv)
