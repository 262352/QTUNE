"""BenchBase bridge for a pre-loaded TPC-C database. No create/load."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET


def run(seconds,out):
    benchmark=os.getenv('QTUNE_BENCHMARK','tpcc')
    if benchmark not in ('twitter','tpcc'):raise ValueError(benchmark)
    tree=ET.parse(os.getenv("QTUNE_BENCH_CONFIG") if benchmark=='twitter' else os.getenv("TPCC_CONFIG","/opt/dtune/tpcc.local.xml"))
    if benchmark=='twitter' and tree.findtext('url').split('?')[0].split('/')[-1]!='qttwitter':
        raise ValueError('Expected isolated Twitter schema')
    if len(tree.findall("./works/work"))!=1 or seconds<1:
        raise ValueError("One timed phase required")
    tree.find("./works/work/time").text=str(seconds)
    home=Path(os.getenv("BENCHBASE_HOME","/opt/dtune/benchbase"))
    with tempfile.TemporaryDirectory(dir=out.parent) as tmp:
        cfg=Path(tmp)/"config.xml"
        tree.write(cfg)
        cfg.chmod(0o600)
        command=[os.getenv("JAVA_BIN","/usr/bin/java"),"-Xms256m","-Xmx2g","-jar","benchbase.jar",
                 "-b",benchmark,"-c",str(cfg),"--create=false","--load=false","--execute=true","-d",tmp]
        with out.with_suffix(".log").open("w") as log:
            subprocess.run(command,cwd=home,stdout=log,stderr=subprocess.STDOUT,check=True,timeout=seconds+120)
        text=re.sub(r"\x1b\[[0-9;]*m","",out.with_suffix(".log").read_text(errors="replace"))
        if not re.search(r"Unexpected SQL Errors:\s*<EMPTY>\s*Unknown Status Transactions:",text):
            raise RuntimeError("BenchBase missing clean SQL summary")
        summary,=Path(tmp).glob("*.summary.json")
        obj=json.loads(summary.read_text())
        if obj["DBMS Type"].upper()!="MYSQL":
            raise RuntimeError("Not MySQL")
        tps=float(obj["Throughput (requests/second)"])
        p95=float(obj["Latency Distribution"]["95th Percentile Latency (microseconds)"])/1000
        out.write_text(f"tps: {tps}\np95: {p95}\n")


if __name__=="__main__":
    run(int(sys.argv[1]),Path(sys.argv[2]).resolve())
