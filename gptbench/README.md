# GPTuner on the dedicated MySQL benchmark instance

Only run on an idle, disposable benchmark instance. This driver restarts MySQL.
It never starts ODTune. Run from Qtune with PYTHONPATH=. and an isolated
Python 3.11 environment in state/gpt100/env. Install SWIG and pyrfr first.
Upstream source in sources/GPTuner at 89401e61925c173f283cc283c847fb0943efdb37.
Use the existing DTune protected API environment, MySQL service, TPC-C,
Twitter XML and BenchBase distribution. Run gptbench/datasets.py smallbank
ycsb tpch once for absent schemas. Extract the gregrahn/join-order-benchmark
master archive under state/gpt100. Run gptbench/analytics.py to fetch and
verify the CWI JOB data before the last workload. Run gptbench/run.py.

The DeepSeek adapter scores the DiagTune catalog in batches of 30, sums
system and workload scores (plus slow query plan scores on analytical
workloads), ranks among supported bounded numeric/boolean knobs, takes
50 and requests dependencies. It uses upstream MySQL tuning lake entries
and existing structured knowledge when available and updates ranges in
legal step units. This replaces upstream hardcoded API/paths and the
five-pass knowledge regeneration. The bounded adapter does not support
every catalog knob. The two upstream space builders run in a temporary
directory. SMAC 2.0.2 uses 10 Latin hypercube points, 30 measured coarse
candidates then 70 fine candidates including transfer of coarse history.
Baseline is measured separately, included as prior, and not charged to
the 100 candidate budget. Duplicates reuse measurements. Two coupled
inequalities are enforced before deployment. Readback mismatches are
rejected and do not enter the CSV. Check rejected.jsonl for exclusions.

Use 10 clients with repeatable read, 30 s warmup and a separate 120 s
measurement, unlimited rate. BenchBase uses TPC-C SF20, Twitter SF10,
YCSB B SF1000 (one million rows; 95 percent read and 5 percent update),
SmallBank SF1. Analytical tests are timed MySQL read-only replay of the
22 GPTuner TPC-H templates (SF1, Q15 CTE) or 113 JOB queries with a
seeded order staggered over 10 workers. Count only completions before
the deadline and report coverage. These are windowed QPS tests, not
standard TPC-H scores or fixed-set completion times. No data reload
between rounds. Keep durability and restart MySQL at every measurement.

Results are local in state/gpt100. Read status.json, summary.json and
<workload>/rounds.csv. history.json stores parameters and timings. A
clean restart resumes from measured records and rebuilds the optimizer
from those observations. Do not rely on identical RNG sequence on resume.
If interrupted without cleanup inspect the saved .gpt100-held fragment
before restarting. Never commit state or XML files.
