#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
export PYTHONPATH="$PWD/agentbench:$PWD/gptbench:$PWD" PYTHONDONTWRITEBYTECODE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
py=state/gpt100/env/bin/python
p=state/ycsbA50
mkdir -p "$p/classes"
exec 9>"$p/launch.lock"
flock -n 9
if [[ ! -f $p/classes/com/oltpbenchmark/benchmarks/ycsb/YCSBWorker.class || gptbench/YCSBWorker.java -nt $p/classes/com/oltpbenchmark/benchmarks/ycsb/YCSBWorker.class ]]; then
    javac -proc:none -cp '/opt/dtune/benchbase/*:/opt/dtune/benchbase/lib/*' -d "$p/classes" gptbench/YCSBWorker.java
fi
if [[ ! -f $p/ready.json ]]; then
    "$py" -u gptbench/worka_db.py >>"$p/load.log" 2>&1
fi
exec "$py" -u gptbench/worka.py
