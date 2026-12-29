#!/usr/bin/env bash
# Stand by only for a failed initial load. Never start another tuning worker.
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
p=state/ycsbA50
exec 8>"$p/load-recovery.lock"
flock -n 8
while kill -0 "$1" 2>/dev/null; do
    [[ ! -f $p/ready.json ]] || exit 0
    sleep 10
done
[[ ! -f $p/ready.json && -f $p/init.done && ! -e $p/status.json ]] || exit 0
grep -Eq 'TimeoutError|timed out|Lost connection|server has gone away' "$p/load.log" || exit 1
for i in {1..180}; do
    n=$(mysql --defaults-file="$PWD/$p/client.cnf" -NBe "SELECT COUNT(*) FROM information_schema.processlist WHERE db='ycsba' AND command='Query'") || exit 1
    if [[ "$n" == 0 ]]; then
        echo "Resuming from last committed batch"
        exec bash gptbench/worka_start.sh
    fi
    sleep 30
done
exit 1
