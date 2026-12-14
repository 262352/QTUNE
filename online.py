"""Run on an isolated TPC-C instance. Writes are opt-in, bounded, and restored."""
import argparse
import fcntl
import os
import signal
import tempfile
import time
from pathlib import Path
from alignment import infer, MODEL
from core import STATE, save, sql, workload
from council import council, check, ALLOWED
from estimates import explain
from expand import V2
from feedback import feedback, measure
from resources import snapshot, SESSION


def difference(base,target):
    return {k:v for k,v in target.items() if v!=base[k]}


def apply(base,target,owned):
    s=snapshot()
    if s["current"]!=base or s["status"].get("Threads_connected",2)>1:
        raise RuntimeError("MySQL busy or changed")
    changes=difference(base,target)
    check(s,changes)
    for k,v in changes.items():
        owned[k]=v
        sql("SET GLOBAL "+k+"="+str(v))
    if snapshot()["current"]!=target:
        raise RuntimeError("MySQL adjusted the proposed value")


def restore(base,owned):
    current=snapshot()["current"]
    failures=[]
    for k,v in owned.items():
        if current[k]==base[k]:
            continue
        if k not in ALLOWED or current[k]!=v:
            failures.append(k)
            continue
        try:
            sql("SET GLOBAL "+k+"="+str(base[k]))
        except Exception:
            failures.append(k)
    if failures or snapshot()["current"]!=base:
        raise RuntimeError("Check original.json before continuing. Restoration incomplete: "+str(failures))


def accepts(candidate,best):
    return candidate["tps"]>=best["tps"]*1.02 and candidate["p95"]<=best["p95"]*1.05


def run(args):
    start=time.monotonic()
    out=Path(tempfile.mkdtemp(dir=STATE,prefix="run-"))
    print(out,flush=True)
    original=snapshot()["current"]
    save(out/"original.json",original)
    model=V2 if args.v2 else MODEL
    if not model.is_file():
        raise RuntimeError("Fit frozen encoder first")
    os.environ.setdefault("QTUNE_FAST","1")
    os.environ["QTUNE_USAGE"]="1"
    history=[]
    incumbent=None
    groups={}
    target=original
    for i in range(args.rounds+1):
        tick=time.monotonic()
        owned={}
        save(out/"pending.json",dict(round=i,target=target))
        try:
            apply(original,target,owned)
            sample=measure(args.wrapper,args.seconds,out/f"{i}.txt")
            save(out/f"{i}-measurement.json",sample)
            rows=sample["rows"]
            if not groups:
                groups={f"g{j}":g for j,g in enumerate(infer(rows,model=model))}
            reference=incumbent or sample
            stats=feedback(rows,reference["rows"] if incumbent else [])
            by_id={r["id"]:r for r in rows}
            # Preserve group identity; unseen templates get a separate overflow cohort.
            known={r["id"] for g in groups.values() for r in g}
            unseen=[r for r in rows if r["id"] not in known]
            if unseen:
                groups.setdefault("new",[]).extend(infer(unseen,limit=1,model=model)[0])
            for group in groups.values():
                for r in group:
                    key=r["id"]
                    if key in by_id:
                        r.update(by_id[key])
                    else:
                        stats.setdefault(key,feedback([], [r])[key])
                        r.update(no_index=0,sort_merges=0,tmp_disk=0)
            accepted=incumbent is None or accepts(sample["metrics"],reference["metrics"])
            if accepted:
                incumbent=sample
            trial=difference(reference["config"],target)
            event=dict(round=i,trial=trial,log_waits=sample["counters"].get("Innodb_log_waits"),accepted=accepted,metrics=sample["metrics"],
                       reference=reference["metrics"] if i else None,
                       by_state={state:[k for k,v in stats.items() if v["state"]==state]
                                 for state in ("faster","slower","stable","unknown")})
            history.append(dict(event,config=target))
            save(out/"history.json",history)
            # When rejected, plan and generate the next action from the incumbent.
            if not accepted:
                restore(original,owned)
                owned={}
                apply(original,incumbent["config"],owned)
            s=snapshot()
            estimates=explain(rows)
            context=dict(incumbent=s["current"],recent=[{k:v for k,v in h.items() if k!="config"}
                         for h in history[-3:]],measured_counters=sample["counters"],
                         measured_avg_cores=sample["avg_container_cores"],baseline_only=i==0)
            result=council(groups,stats,estimates["plans"],s,history,context,args.probe and i<args.rounds)
            action=result["selected"]["changes"]
            target=s["current"]|action
            overrides={k:v for k,v in action.items() if k in SESSION}
            preview=explain(rows,overrides) if overrides else None
            changed=[k for k,v in estimates["plans"].items() if preview and k in preview["plans"]
                     and v!=preview["plans"][k]]
            record=dict(event=event,context=context,queries=stats,estimates=estimates,
                        session_preview=preview,changed_plans=changed,decision=result,
                        seconds=time.monotonic()-tick,proposal_only=i==args.rounds or not action)
            save(out/f"{i}-decision.json",record)
            print(i,event["metrics"],{k:len(v) for k,v in event["by_state"].items()},
                  "accepted",accepted,"next",action,"elapsed",round(record["seconds"],2),flush=True)
        finally:
            restore(original,owned)
        if not action:
            break
    save(out/"summary.json",dict(total_seconds=time.monotonic()-start,best=incumbent["metrics"],
         changes=difference(original,incumbent["config"]),restored=True,encoder=model.name))
    print("Restored",out,flush=True)


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--run-tpcc",action="store_true",required=True)
    parser.add_argument("--rounds",type=int,default=1)
    parser.add_argument("--seconds",type=int,default=30)
    parser.add_argument("--wrapper",default=str(Path(__file__).with_name("bench.py")))
    parser.add_argument("--probe",action="store_true",help="Require a bounded untested trial if available")
    parser.add_argument("--v2",action="store_true")
    args=parser.parse_args()
    if args.seconds<5 or args.rounds<0:
        parser.error("Require seconds >= 5 and rounds >= 0")
    def stop(*_):
        raise KeyboardInterrupt()
    signal.signal(signal.SIGTERM,stop)
    with (STATE/"online.lock").open("w") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        run(args)
