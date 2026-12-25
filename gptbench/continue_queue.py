"""One-time handoff for a live legacy gpt38stream queue. No database polling."""
import csv
import fcntl
import json
import os
from pathlib import Path
import signal
import sys
import time

def read(path):
    return json.loads(path.read_text())

def finished_tpcc(d):
    with (d/'tpcc/rounds.csv').open() as f:
        rows=list(csv.DictReader(f))
    return ([int(x['round']) for x in rows]==list(range(101))
            and rows[-1]['phase']=='fine' and len(read(d/'tpcc/history.json'))==101)

def idle_window(d,pid):
    s=read(d/'status.json')
    if (s['pid'],s['workload'],s['round'],s['stage'],s['state'])!=(
            pid,'twitter',0,'coarse','restore template'):
        return False
    if not (d/'import.json').exists():return False
    a=read(d/'import.json')
    if not (a.get('complete') and a['workload']=='twitter' and a['bytes']==a['total']>0):
        return False
    with (d/'queue.log').open('rb') as f:
        f.seek(max(0,f.seek(0,2)-512))
        return f.read().rstrip().endswith(b'Reloading completed')

def verify_ready(d):
    pid=int((d/'pid').read_text())
    assert finished_tpcc(d) and idle_window(d,pid)
    assert read(d/'restored.json')['restored']
    assert not (d/'twitter/rounds.csv').exists()
    assert (d.parent/'gpt38/twitter.sql').stat().st_size==read(d/'import.json')['total']

def wait(d,pid):
    proc=Path('/proc')/str(pid)
    def identity():
        assert int((d/'pid').read_text())==pid
        assert b'state/gpt38stream/handoff.py' in (proc/'cmdline').read_bytes().split(b'\0')
        assert (proc/'fd/1').samefile(d/'queue.log')
    identity()
    assert not (d/'restored.json').exists()
    print('Waiting for TPC-C completion and first Twitter restore',flush=True)
    while True:
        s=read(d/'status.json')
        if not proc.exists():raise RuntimeError('legacy queue stopped')
        if s['workload']=='tpcc':
            time.sleep(1 if s['round']>=99 else 10)
            continue
        if s['workload']!='twitter' or s['state'] not in ('restart','restore template'):
            raise RuntimeError('outside safe switch window')
        if idle_window(d,pid):
            assert finished_tpcc(d)
            assert not (d/'twitter/rounds.csv').exists()
            assert not (proc/'task'/str(pid)/'children').read_text().strip()
            identity()
            assert idle_window(d,pid)
            # The old driver is sleeping after a successful import. Its
            # SIGTERM handler restores the original service configuration.
            os.kill(pid,signal.SIGTERM)
            break
        time.sleep(.3)
    print('TPC-C finished. Waiting for legacy service cleanup',flush=True)
    with (d.parent/'online.lock').open('a') as f:
        fcntl.flock(f,fcntl.LOCK_EX)
        verify_ready(d)
    print('Starting new driver at Twitter baseline',flush=True)
    from official import main
    with (d/'queue.log').open('a') as log:
        os.dup2(log.fileno(),1)
        os.dup2(log.fileno(),2)
    main(after_tpcc=True)

if __name__=='__main__':
    if not __debug__:raise RuntimeError('assertions required')
    os.umask(0o077)
    assert os.environ['GPTUNER_TPCC_MODE']=='continuous'
    d=Path('state/gpt38stream').resolve()
    with (d/'switch.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        wait(d,int(sys.argv[1]))
