"""Read-only, co-located Linux + MySQL 8.0.30+ probe. Bounds are not quotas."""
from decimal import Decimal
import math
import os
from pathlib import Path
import shutil
from core import sql, KNOBS

POOL, SORT, JOIN, READ, TMP, LOG, BIN, REDO, IO, IOM, HIGH, LOW, SCAN, SMOOTH, NEIGH = KNOBS
SESSION = (SORT, JOIN, READ, TMP, BIN)
RULES = [(IO,IOM),(LOW,HIGH)]


def sysnum(p):
    try:
        v=Path(p).read_text().strip().split()[0]
        return None if v=="max" else int(v)
    except FileNotFoundError:
        return None


def system():
    m={a.rstrip(":"):int(b)*1024 for a,b,*_ in
       (l.split() for l in Path("/proc/meminfo").read_text().splitlines())}
    root=Path("/sys/fs/cgroup")
    if not (root/"cgroup.controllers").exists():
        raise RuntimeError("This probe requires cgroup v2; no host-only fallback")
    cg=next(l.split("::",1)[1] for l in Path("/proc/self/cgroup").read_text().splitlines() if l.startswith("0::"))
    node=(root/cg.lstrip("/")).resolve()
    if not node.is_relative_to(root) or not (node/"memory.max").exists():
        raise RuntimeError("Cannot locate current memory cgroup")
    cpus=float(len(os.sched_getaffinity(0)))
    head=m["MemAvailable"]
    total=m["MemTotal"]
    caps=[]
    while True:
        cap=sysnum(node/"memory.max")
        used=sysnum(node/"memory.current")
        if cap is not None:
            total=min(total,cap)
            head=min(head,max(0,cap-used))
        if (node/"cpu.max").exists():
            q,period=(node/"cpu.max").read_text().split()
            if q!="max":
                cpus=min(cpus,int(q)/int(period))
        if (node/"io.max").exists():
            caps.extend((node/"io.max").read_text().splitlines())
        if node==root:
            break
        node=node.parent
    return dict(host_total=m["MemTotal"],host_available=m["MemAvailable"],
                effective_total=total,available=head,cpus=cpus,io_limits=caps)


def snapshot():
    sys=system()
    conf=dict(sql("SHOW GLOBAL VARIABLES"))
    status={k:int(v) for k,v in sql("SHOW GLOBAL STATUS") if v.isdigit()}
    if not conf["version"].startswith("8.0.") or REDO not in conf:
        raise ValueError("Requires co-located MySQL 8.0.30+")
    raw={k:[int(Decimal(a)),int(Decimal(b))] for k,a,b in sql(
        "SELECT LOWER(variable_name),min_value,max_value FROM performance_schema.variables_info "
        "WHERE variable_name IN ("+",".join(repr(k) for k in KNOBS)+")")}
    now={k:int(Decimal(conf[k])) for k in KNOBS}
    if any(Decimal(conf[k])!=now[k] for k in KNOBS):
        raise ValueError("Fractional knob present; refusing to round baseline")
    db=Path(conf["datadir"])
    redo=(db/(conf.get("innodb_log_group_home_dir") or ".")).resolve()
    tmp=[Path(x) for x in conf["tmpdir"].split(":")]
    paths=[db,redo]+tmp
    disks={str(p):dict(dev=p.stat().st_dev,free=shutil.disk_usage(p).free) for p in paths}
    poll="Innodb_log_waits Innodb_buffer_pool_pages_free Innodb_buffer_pool_pages_total Innodb_buffer_pool_reads Innodb_buffer_pool_read_requests Innodb_buffer_pool_wait_free Innodb_os_log_written Binlog_cache_disk_use Max_used_connections Threads_connected Uptime Innodb_buffer_pool_pages_dirty Innodb_row_lock_time Innodb_row_lock_waits Innodb_data_reads Innodb_data_writes"
    info=dict(system=sys,disks=disks,data=str(db),redo=str(redo),tmp=list(map(str,tmp)),version=conf["version"],
              db_bounds=raw,current=now,connections=int(conf["max_connections"]),
              pool_chunk=int(conf["innodb_buffer_pool_chunk_size"]),
              pool_step=int(conf["innodb_buffer_pool_chunk_size"])*int(conf["innodb_buffer_pool_instances"]),
              status={k:status[k] for k in poll.split() if k in status})
    return info


def plan(s, reserve=.25, fanout=2, temp_per_session=None):
    if not 0<reserve<1 or fanout<1:
        raise ValueError("Invalid reserve or operation concurrency")
    base=s["current"]
    db=s["db_bounds"]
    n=s["connections"]
    mult={SORT:n*fanout,JOIN:n*fanout,READ:n,TMP:n*fanout,BIN:n,LOG:1,POOL:1}
    # Reserve potential concurrent allocations in addition to observed memory use.
    session=sum(base[k]*mult[k] for k in SESSION)
    extra=max(0,int((1-reserve)*s["system"]["available"])-session)
    disk={d["dev"]:int((1-reserve)*d["free"]) for d in s["disks"].values()}
    temp=temp_per_session if temp_per_session is not None else base[TMP]*fanout
    if temp<0:
        raise ValueError("Negative temporary space")
    for dev in {s["disks"][p]["dev"] for p in s["tmp"]+[s["data"]]}:
        disk[dev]-=temp*n
    if min(disk.values())<0:
        raise ValueError("Insufficient disk headroom for temp reserve")
    redo_room=disk[s["disks"][s["redo"]]["dev"]]
    bounds={k:list(db[k]) for k in KNOBS}
    for k,factor in mult.items():
        bounds[k][1]=min(bounds[k][1],base[k]+extra//factor)
    bounds[REDO][1]=min(bounds[REDO][1],base[REDO]+redo_room)
    bounds[IO][1]=min(bounds[IO][1],s.get('io_limits',base)[IO])
    bounds[IOM][1]=min(bounds[IOM][1],s.get('io_limits',base)[IOM])
    steps={POOL:s["pool_step"],REDO:1024*1024,SORT:128,JOIN:128,READ:4096,BIN:4096}
    for k,step in steps.items():
        lo,hi=bounds[k]
        bounds[k]=[((lo+step-1)//step)*step,hi//step*step]
    return dict(bounds=bounds,steps=steps,memory_growth=extra,possible_session_bytes=session,
                temp_reserve_per_volume=temp*n,redo_growth=redo_room,multipliers=mult,
                reserve=reserve,fanout=fanout,io_policy="Configured bounds, not measured device throughput")


def validate(c,s,p):
    if set(c)!=set(KNOBS):
        raise ValueError("Missing or unsupported knob")
    cost=0
    for k,v in c.items():
        lo,hi=p["bounds"][k]
        if type(v)!=int or not lo<=v<=hi or v%p["steps"].get(k,1):
            raise ValueError("Outside effective limits: "+k)
        cost+=max(0,v-s["current"][k])*p["multipliers"].get(k,0)
    if cost>p["memory_growth"]:
        raise ValueError("Combined memory budget exceeded")
    if c[TMP]>s["current"][TMP] and p["temp_reserve_per_volume"] < c[TMP]*s["connections"]*p["fanout"]:
        raise ValueError("Recalculate temporary disk reserve before raising tmp_table_size")
    for a,b in RULES:
        if c[a]>c[b]:
            raise ValueError(a+" > "+b)
    if any(c[k]>s.get("io_limits",s["current"])[k] for k in (IO,IOM)):
        raise ValueError("Uncalibrated IOPS")
    return cost
