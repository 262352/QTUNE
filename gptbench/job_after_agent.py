"""One-shot JOB retry. Do not queue on online.lock until the AgentTune handoff is complete."""
import csv, fcntl, json, math, os, shutil, signal, subprocess, sys, time
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
STATE=ROOT/'state'
A=STATE/'agent50'
D=STATE/'gpt38stream'
J=D/'job'

def read(path):
    return json.loads(path.read_text())

def done(path):
    if not path.is_file():return False
    with path.open() as f:rows=list(csv.DictReader(f))
    return ([int(r['round']) for r in rows]==list(range(51))
            and all(math.isfinite(float(r['throughput'])) and float(r['throughput'])>0 for r in rows))

def ready():
    if not all(done(A/w/'rounds.csv') for w in ('job','smallbank')):return False
    status=read(A/'status.json')
    return (status.get('workload')=='all' and status.get('state')=='finished with 0 failed workloads'
            and read(A/'failed.json')==[] and read(A/'restored.json')['restored'] is True)

def report(stage):
    tmp=J/'waiting.tmp'
    tmp.write_text(json.dumps(dict(pid=os.getpid(),stage=stage,utc=time.strftime('%FT%TZ',time.gmtime()))))
    tmp.replace(J/'handoff.json')
    print(stage,flush=True)

def check():
    m=read(D/'manifest.json')
    expected=dict(coarse=30,fine=70,seed=1,initial_design=10,terminals=10,measurement=120,
                  warmup=30,confirmations=2,objective='throughput',model='deepseek-flash')
    assert all(m[k]==v for k,v in expected.items()) and m['units']['job']=='queries/s'
    assert len(m['knobs'])==38 and read(D/'failed.json')==['job']
    assert read(D/'restored.json')['restored'] and (STATE/'gpt100/job.ready').exists()
    assert (D/'bounds.json').is_file() and (STATE/'gpt38/knowledge.ready').exists()
    assert not any((J/name).exists() for name in ('rounds.csv','history.json','smac3_output'))
    assert not (J/'knowledge_collection').is_symlink()
    return m

def run():
    import official as g
    m=check()
    assert g.D==D and g.CONTINUOUS=='continuous'
    assert g.names()==m['knobs']==g.TARGET.read_text().split()
    assert subprocess.check_output(['git','-C',str(g.SRC),'rev-parse','HEAD'],text=True).strip()==m['gptuner']
    assert len(g.analytics.queries('job'))==113
    assert g.OLD.is_file() and not g.OLD.is_symlink() and not g.HELD.exists()
    assert not g.OLD.with_suffix('.agent50-held').exists()
    assert not g.OLD.with_name('zz-zz-agent50.cnf').exists()
    assert shutil.disk_usage('/var/lib/mysql').free>=12*1024**3
    assert not int(g.sql("select count(*) from information_schema.processlist where command!='Daemon' and id!=connection_id()")[0][0])
    assert ready() and not paused()
    before=g.OLD.read_bytes()
    g.save(J/'retry.json',dict(previous_status=read(D/'status.json'),previous_failures=read(D/'failed.json'),
                              previous_restore=read(D/'restored.json'),settings=m,only='job'))
    (D/'pid').write_text(str(os.getpid()))
    signal.signal(signal.SIGTERM,lambda *_:sys.exit(143))
    report('running JOB only')
    try:
        g.OLD.rename(g.HELD)
        g.save(D/'restored.json',dict(restored=False))
        g.status('job','setup',0,0,'clean default restart after AgentTune')
        g.restart()
        g.verify(dict(g.sql('show global variables')),True)
        g.run('job')
        with (J/'rounds.csv').open() as f:
            assert [int(r['round']) for r in csv.DictReader(f)]==list(range(101))
    finally:
        signal.signal(signal.SIGTERM,signal.SIG_IGN)
        if g.HELD.exists() and not g.OLD.exists() and g.HELD.read_bytes()==before:
            g.HELD.rename(g.OLD)
            g.restart()
            g.save(D/'restored.json',dict(restored=g.OLD.read_bytes()==before))
    assert read(D/'restored.json')['restored']
    g.save(D/'failed.json',[])
    g.status('all','done',None,0,'finished []')
    report('completed and restored')

def paused():
    return any((p/'PAUSE').exists() for p in (A,D,J))

def main():
    os.chdir(ROOT)
    os.umask(0o077)
    os.environ['GPTUNER_TPCC_MODE']='continuous'
    guard=(J/'handoff.lock').open('a')
    fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
    check()
    report('waiting for AgentTune JOB and SmallBank 50/50 and MySQL restoration')
    while True:
        if paused():
            report('paused')
            return
        if ready():
            with (STATE/'online.lock').open('a') as lock:
                try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
                except BlockingIOError:pass
                else:
                    if ready() and not paused():
                        run()
                        return
        time.sleep(45)

if __name__=='__main__':main()
