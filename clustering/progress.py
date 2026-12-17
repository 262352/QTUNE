"""Publish per-trial CSV from atomic artifacts. Does not interact with MySQL."""
import json, time, sys
from pathlib import Path
from summarize_trial import report
from audit_trial import audit

def follow(out,pid):
    last=0
    while True:
        file=out/'history.json'
        if file.exists():
            h=json.loads(file.read_text())
            if len(h)>last:
                report(out)
                audit(out)
                last=len(h)
        proc=Path('/proc')/str(pid)/'cmdline'
        if (out/'restored.json').exists() or not proc.exists() or not any(x in proc.read_bytes() for x in (b'formal.py',b'coop10.py')):
            if file.exists():
                report(out)
                audit(out)
            break
        time.sleep(15)

if __name__=='__main__':follow(Path(sys.argv[1]),int(sys.argv[2]))
