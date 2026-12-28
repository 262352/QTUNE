"""Retry only a failed catalog handshake before BenchBase starts executing."""
import subprocess
import time

def warmup(run,log,report):
    for attempt in range(3):
        try:
            return run()
        except subprocess.CalledProcessError:
            text=log.read_text(errors="replace") if log.exists() else ""
            if (attempt==2 or "SQLNonTransientConnectionException: Got timeout reading communication packets" not in text
                or "BenchmarkModule.refreshCatalog" not in text
                or any(x in text for x in ("PHASE START","Creating 10 virtual terminals","Launching the","MEASURE"))):
                raise
            report(attempt+1)
            time.sleep(15*(attempt+1))
