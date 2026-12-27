"""Delayed fallback for the experiment only. No inference, no access to Codex quota."""
from pathlib import Path
import csv, fcntl, hashlib, json, math, os, shutil, subprocess, sys, time

ROOT=Path(__file__).resolve().parents[1]
D=ROOT/'state/agent50'
ORIGINAL=Path('/etc/mysql/mysql.conf.d/zz-diagtune-tuning.cnf')
HELD=ORIGINAL.with_suffix('.agent50-held')
PATCH=ORIGINAL.with_name('zz-zz-agent50.cnf')
WAIT=5*60*60
def digest(path):
    return hashlib.sha256(path.read_bytes()).digest()

def completed(work):
    for w in work:
        path=D/w/'rounds.csv'
        if not path.exists():return False
        with path.open() as f:rows=list(csv.DictReader(f))
        if [int(x['round']) for x in rows]!=list(range(51)):return False
        if not all(math.isfinite(float(r['throughput'])) and float(r['throughput'])>0 for r in rows):
            return False
    return True

def active():
    # A maturing recovery also checks the actual experiment lock before any restart.
    for p in Path('/proc').glob('[0-9]*/cmdline'):
        try:
            args=p.read_bytes().split(b'\0')
            if b'agentbench/queue50.py' in args and (p.parent/'cwd').resolve()==ROOT:
                return True
        except OSError:pass
    return False

def event(detail):
    print(time.strftime('%FT%TZ',time.gmtime()),detail,flush=True)

def main(check=False):
    os.umask(0o077)
    os.chdir(ROOT)
    work=json.loads((D/'manifest.json').read_text())['workloads']
    assert len(set(work))==6
    if check:
        print('running',active(),'completed',completed(work),'paused',(D/'PAUSE').exists())
        return
    only=(D/'fallback.lock').open('a')
    fcntl.flock(only,fcntl.LOCK_EX|fcntl.LOCK_NB)
    (D/'fallback.pid').write_text(str(os.getpid()))
    original=digest(HELD if HELD.exists() else ORIGINAL)
    stopped=None
    last_pid=None
    attempts=0
    event('watching this queue only')
    while not (D/'PAUSE').exists():
        if attempts:worker.poll()
        pid=(D/'pid').read_text().strip()
        if active():
            stopped=None
            last_pid=pid
        elif completed(work):
            event('all 300 measured steps present, exiting')
            return
        elif stopped is None or last_pid!=pid:
            stopped=time.monotonic()
            last_pid=pid
            event('worker absent, wait five hours for normal recovery')
        elif time.monotonic()-stopped>=WAIT:
            if attempts>=2:
                event('retry limit reached, awaiting manual diagnosis')
                return
            with (ROOT/'state/online.lock').open('a') as lock:
                try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
                except BlockingIOError:
                    time.sleep(60)
                    continue
                if (D/'PAUSE').exists() or active() or completed(work):return
                if not ORIGINAL.is_file() or ORIGINAL.is_symlink() or HELD.exists() or PATCH.exists() or digest(ORIGINAL)!=original:
                    event('unclean exit or changed database configuration, needs inspection')
                    return
                if shutil.disk_usage('/var/lib/mysql').free<8*1024**3:
                    event('low disk space, needs inspection')
                    return
                if subprocess.call(['mysqladmin','ping'],stdout=subprocess.DEVNULL,timeout=15):
                    event('mysql unavailable, needs inspection')
                    return
            # start.sh/queue50.py immediately takes its own exclusive lock and verifies idle MySQL.
            with (D/'queue.log').open('a') as out:
                worker=subprocess.Popen(['bash','agentbench/start.sh'],stdin=subprocess.DEVNULL,
                                        stdout=out,stderr=subprocess.STDOUT,start_new_session=True)
            attempts+=1
            event('resuming missing steps only, pid '+str(worker.pid))
            stopped=time.monotonic()
        time.sleep(60)
    event('paused explicitly, exiting')

if __name__=='__main__':main('--check' in sys.argv)
