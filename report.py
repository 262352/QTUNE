"""Export a restricted research summary. No SQL, source paths, free text or credentials."""
import argparse
import json
from pathlib import Path


def report(path):
    summary=json.loads((path/"summary.json").read_text())
    rounds=[]
    for file in sorted(path.glob("*-decision.json"),key=lambda f:int(f.name.split("-")[0])):
        r=json.loads(file.read_text())
        d=r["decision"]
        clusters={}
        for g,a in d["experts"].items():
            clusters[g]=dict(proposal=a["proposal"],focus=a["decision"]["focus"],
                queries={i:{k:r["queries"][i][k] for k in ("state","calls","mean_ms","baseline_ms",
                    "change_pct","time_fraction","extra_ms")} for i in a["queries"]})
        rounds.append(dict(round=r["event"]["round"],elapsed=r["seconds"],metrics=r["event"]["metrics"],
            actual_change=r["event"]["trial"],accepted=r["event"]["accepted"],clusters=clusters,
            conflicts=d["conflicts"],next_change=d["selected"]["changes"],focus=d["global_decision"]["focus"],
            projected_memory_growth_bytes=d["selected"]["growth_bytes"],
            estimate_count=len(r["estimates"]["plans"]),proposal_only=r["proposal_only"],
            log_waits=r["context"]["measured_counters"].get("Innodb_log_waits")))
    return dict(summary=summary,rounds=rounds)


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("directory",type=Path)
    print(json.dumps(report(parser.parse_args().directory),indent=2))
