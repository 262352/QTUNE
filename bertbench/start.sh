#!/bin/bash
set -eu
cd "$(dirname "$0")/.."
umask 077
export PYTHONPATH="$PWD/bertbench:$PWD/agentbench:$PWD/gptbench:$PWD"
export PYTHONDONTWRITEBYTECODE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
exec state/gpt100/env/bin/python -u bertbench/pilot.py
