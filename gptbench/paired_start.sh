#!/usr/bin/env bash
# usage: bash gptbench/paired_start.sh
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
export PYTHONPATH="$PWD/agentbench:$PWD/gptbench:$PWD"
export PYTHONDONTWRITEBYTECODE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
exec state/gpt100/env/bin/python -u gptbench/paired_queue.py
