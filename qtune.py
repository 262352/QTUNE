"""Offline fit, frozen clustering, live read-only recommendation."""
import argparse
import concurrent.futures as cf
import hashlib
import json
from alignment import train,infer,MODEL
from core import STATE,load_work,save,KNOBS
from resources import snapshot,plan,validate
from agents import ClusterAgent,GlobalAgent


def run(rows,threshold,limit,model,reserve,fanout,temp):
    clusters=infer(rows,threshold,limit)
    s=snapshot()
    p=plan(s,reserve,fanout,temp)
    with cf.ThreadPoolExecutor(max_workers=min(len(clusters),4)) as pool:
        reports=list(pool.map(lambda g:ClusterAgent(g,model).propose(s,p),clusters))
    decision=GlobalAgent(model).coordinate(reports,s,p)
    # The environment may have changed while the agents were working.
    latest=snapshot()
    if s["current"]!=latest["current"] or latest["connections"]!=s["connections"]:
        raise RuntimeError("MySQL settings changed. Retry with a fresh snapshot.")
    final=plan(latest,reserve,fanout,temp)
    validate(decision["config"],latest,final)
    if decision.get("explore"):
        validate(decision["explore"]["config"],latest,final)
    return dict(encoder=hashlib.sha256(MODEL.read_bytes()).hexdigest(),agent_backend=model or "local-policy",
                snapshot=latest,limits=final,clusters=clusters,reports=reports,decision=decision)


def main():
    parser=argparse.ArgumentParser()
    sub=parser.add_subparsers(dest="cmd",required=True)
    fit=sub.add_parser("fit")
    fit.add_argument("--include-live-labels",action="store_true",help="Opt in to additional DeepSeek labeling of unmatched TPC-C identifiers")
    for name in ["cluster","recommend"]:
        subp=sub.add_parser(name)
        subp.add_argument("--input",help="Local JSON template records instead of MySQL digests")
        subp.add_argument("--threshold",type=float,default=.68)
        subp.add_argument("--max-clusters",type=int,default=5)
    subp.add_argument("--reserve",type=float,default=.25)
    subp.add_argument("--fanout",type=int,default=2)
    subp.add_argument("--temp-per-session",type=int,help="Estimated temporary disk reserve per connection in bytes")
    subp.add_argument("--local-model",help="Optional model served at localhost:8000/v1")
    args=parser.parse_args()
    if args.cmd=="fit":
        train(args.include_live_labels)
        return
    rows=load_work(args.input)
    if args.cmd=="cluster":
        obj={"clusters":infer(rows,args.threshold,args.max_clusters)}
    else:
        obj=run(rows,args.threshold,args.max_clusters,args.local_model,args.reserve,args.fanout,args.temp_per_session)
        d=obj["decision"]
        print("Proposed changes",d["changes"],"exploration only",d.get("explore",{}).get("changes"))
    dest=STATE/(args.cmd+".json")
    save(dest,obj)
    print("Cluster sizes",[len(g) for g in obj["clusters"]],"saved",dest)


if __name__=="__main__":
    main()
