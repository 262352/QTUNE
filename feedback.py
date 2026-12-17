"""Measurements, fixed-cohort feedback and plan features."""
import math
import subprocess
import sys
import time
from pathlib import Path
from core import workload
from resources import snapshot

COUNTERS="calls ps examined tmp_disk sort_merges no_index".split()
STATUS="Innodb_log_waits Innodb_buffer_pool_reads Innodb_buffer_pool_read_requests Innodb_buffer_pool_wait_free Innodb_os_log_written Binlog_cache_disk_use Innodb_row_lock_time Innodb_row_lock_waits Innodb_data_reads Innodb_data_writes".split()


def interval(before,after):
    old={r["id"]:r for r in before}
    if set(old)-{r["id"] for r in after}:
        raise ValueError("Digest eviction or reset")
    result=[]
    for r in after:
        diff={k:r[k]-old.get(r["id"],{}).get(k,0) for k in COUNTERS}
        if min(diff.values())<0:
            raise ValueError("Decreasing digest counter")
        if diff["calls"]:
            result.append(dict(r,**diff))
    if not result:
        raise ValueError("No timed statements")
    return result


def cpu():
    return int(dict(line.split() for line in Path("/sys/fs/cgroup/cpu.stat").read_text().splitlines())["usage_usec"])


def measure(wrapper,seconds,path,collector=workload):
    s=snapshot()
    if s["status"].get("Threads_connected",2)>1:
        raise RuntimeError("Benchmark requires an isolated MySQL instance")
    before=collector()
    t=time.monotonic()
    used=cpu()
    subprocess.run([sys.executable,wrapper,str(seconds),str(path)],check=True,timeout=seconds+180)
    elapsed=time.monotonic()-t
    cores=(cpu()-used)/1e6/elapsed
    rows=interval(before,collector())
    end=snapshot()
    if end["current"]!=s["current"] or end["status"]["Uptime"]<s["status"]["Uptime"]:
        raise RuntimeError("External changes detected")
    counters={k:end["status"][k]-s["status"][k] for k in STATUS if k in s["status"]}
    metrics={k:float(v) for k,v in (l.split(": ",1) for l in path.read_text().splitlines()) if k in ("tps","p95")}
    if min(counters.values())<0 or not all(math.isfinite(metrics[k]) and metrics[k]>0 for k in ("tps","p95")):
        raise ValueError("Invalid measurement")
    return dict(rows=rows,metrics=metrics,config=s["current"],counters=counters,
                avg_container_cores=round(cores,3),wall_seconds=round(elapsed,3))


def feedback(current,reference):
    old={r["id"]:r for r in reference}
    new={r["id"]:r for r in current}
    total=sum(r["ps"] for r in current) or 1
    result={}
    def mean(row):
        return row["ps"]/row["calls"]/1e9 if row and row["calls"] else None
    for key in sorted(set(old)|set(new)):
        a,b=old.get(key,{}),new.get(key,{})
        x,y=mean(a),mean(b)
        pct=None
        state="unknown"
        if x and y is not None and min(a["calls"],b["calls"])>=20:
            pct=round(100*(y/x-1),2)
            state="slower" if pct>5 else "faster" if pct< -5 else "stable"
        share=b.get("ps",0)/total
        extra=max(0,(y-x)*b["calls"]) if state=="slower" else 0
        result[key]=dict(state=state,change_pct=pct,baseline_ms=x,mean_ms=y,calls=b.get("calls",0),
                         reference_calls=a.get("calls",0),time_fraction=round(share,6),
                         extra_ms=round(extra,3),priority=round(share+extra*1e9/total,7),
                         **{k:b.get(k,0) for k in COUNTERS[2:]})
    return result


def plan_signals(p):
    return dict(cost=p.get("optimizer_cost"),access=[t.get("access_type") for t in p.get("tables",[])],
                estimated_rows=[t.get("rows_examined_per_scan") for t in p.get("tables",[])],
                flags=p.get("flags",[]))
