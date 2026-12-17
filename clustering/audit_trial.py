import round_store
"""Extract non-secret BenchBase evidence for each measured round."""
import re,json,csv,sys,hashlib,zipfile
from pathlib import Path

def audit(out):
    hist=json.loads((out/'history.json').read_text())
    rows=[]
    for x in hist:
        i=x['round']
        path=out/f'{i}.log'
        if path.exists():
            raw=path.read_bytes()
        else:
            with zipfile.ZipFile(out/'benchbase-raw.zip') as archive:
                raw=archive.read(out.name+'/'+path.name)
        log=re.sub(r'\x1b\[[0-9;]*m','',raw.decode(errors='replace'))
        phase=re.search(r'PHASE START.*?\[Time=(\d+)\].*?\[WarmupTime=(\d+)\].*?\[ActiveWorkers=(\d+)\]',log)
        m=re.search(r'nanoSeconds=(\d+), measuredRequests=(\d+)\) = ([\d.]+) requests/sec',log)
        duration,requests,tps=m.groups()
        assert int(requests)>0 and abs(int(requests)*1e9/int(duration)-float(tps))<1e-5
        assert abs(x['metrics']['tps']-float(tps))<1e-5
        assert re.search(r'Unexpected SQL Errors:\s*<EMPTY>\s*Unknown Status Transactions:',log)
        measurement=round_store.read(out,f'{i}-measurement.json')
        assert measurement['config']==x['config']
        time=lambda marker: next(line.split('] ',1)[1][:23] for line in log.splitlines() if marker in line)
        rows.append(dict(round=i,measure_start=time('MEASURE ::'),measure_stop=time('TERMINATE ::'),
                     seconds_setting=phase[1],warmup=phase[2],workers=phase[3],
                     timed_s=round(int(duration)/1e9,4),requests=requests,req_s=tps,unexpected_sql_errors=0,
                     redo_bytes=measurement['counters']['Innodb_os_log_written'],sha256=hashlib.sha256(raw).hexdigest()))
    with (out/'benchbase.csv').open('w') as f:
        w=csv.DictWriter(f,fieldnames=rows[0]);w.writeheader();w.writerows(rows)
    return len(rows)

if __name__=='__main__':audit(Path(sys.argv[1]))
