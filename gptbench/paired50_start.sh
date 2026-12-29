#!/usr/bin/env bash
set -euo pipefail
cd /root/OB/Qtune
umask 077
mkdir -p state/paired50
log="${PAIRED50_LOG:-state/paired50/run.log}"
exec >>"$log" 2>&1
export PYTHONPATH="$PWD/agentbench:$PWD/gptbench:$PWD"
export PYTHONDONTWRITEBYTECODE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
exec state/gpt100/env/bin/python -u gptbench/paired50_driver.py
