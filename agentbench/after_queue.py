"""One-shot continuation after a clean queue exit with incomplete workloads."""
import os,fcntl,json,sys
from pathlib import Path
from fallback import D, ROOT, ORIGINAL, PATCH, HELD, active, completed

def main(expected):
    os.chdir(ROOT)
    os.umask(0o077)
    guard=(D/'after.lock').open('a')
    fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
    print('Waiting for worker',expected,flush=True)
    with (ROOT/'state/online.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        if (D/'PAUSE').exists() or (D/'pid').read_text().strip()!=expected:return
        if active() or not ORIGINAL.is_file() or HELD.exists() or PATCH.exists():return
        def load(name):return json.loads((D/name).read_text())
        if not load('status.json')['state'].startswith('finished with '):return
        if not load('restored.json')['restored'] or not load('failed.json'):return
        if completed(load('manifest.json')['workloads']):return
    print('Resuming unfinished workloads after clean release',flush=True)
    with (D/'queue.log').open('a') as log:
        os.dup2(log.fileno(),1)
        os.dup2(log.fileno(),2)
    os.execv('/bin/bash',['bash','agentbench/start.sh'])

if __name__=='__main__':main(sys.argv[1])
