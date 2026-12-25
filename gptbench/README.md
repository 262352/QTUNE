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

## Official-38 experiment (separate from the first adapter)

Use a clean state/gpt38 directory on this dedicated MySQL benchmark host.
Run gptbench/official_kg.py once and then gptbench/official.py from the
repository root with PYTHONPATH=. in the benchmark environment. Keep
state/gpt100/env and the original dataset resources. The pre-existing
DiagTune and GPTuner checkouts are required. Do not reuse an old SMAC
directory. The script refuses existing round CSVs.

The eligible list is the ordered intersection of GPTuner's released 44
MySQL knobs and the 186 DiagTune knobs. The upstream selector skips scoring
when the target file exists. Run five passes of the released knowledge
pipeline in a copy. Use DeepSeek for all API calls, including nested KGTrans
votes, and count tokens from the provider. Accept "bytes" as a synonym
for B. Use the original coarse and fine optimizer methods. Fine budget
100 includes all 30 transferred evaluations. Each new best or tie gets
two fresh evaluations. The median objective and corresponding measurement
are returned to SMAC and logged. A failed deployment or repeat gets the
upstream penalty, never a fabricated measurement. These trials consume
budget. The separate default tests for each stage are outside that budget.

As in the released MySQL adapter, restart and use SET GLOBAL. Preserve
the local DiagTune starting configuration and durability. Reload the
TPC-C, Twitter and SmallBank template into isolated g38 schemas before
each evaluation. Repeated import sessions alone omit binlog writes on
the standalone instance. Workload connections retain normal logging.
Do not deploy pool plus 10 simultaneous join/sort buffers exceeding the
shared-host memory safety check, or a connection cap below 10. Log
effective values after MySQL rounds requested sizes. The local 30+120 s
protocol reports throughput and P95. The original run optimized TPC-H latency. The current driver
maximizes throughput for all workloads. JOB uses the local timed replay
extension. history.json records each sample; rounds.csv contains one row
per optimizer call. The stage baseline is separate. Queue progress and
results are under state/gpt38 only.

## Host-constrained official-38 rerun

The corrected driver writes to state/gpt38fixed, leaving state/gpt38 intact.
It uses the original five-pass DeepSeek knowledge and the same 38 knobs,
stage budgets, optimizer and confirmation policy. It imports only default
settings from the earlier baseline to exclude a parked tuning fragment.
No measured objective from an older experiment is passed to SMAC.

The adapter now constrains the copied metadata before space construction.
It reserves 25% of currently available memory. Within the remaining budget,
80% is the maximum pool size (rounded down to a whole pool resize step)
and 15% covers one join buffer per terminal. The runtime safety check
still applies when host conditions change. This is an experimental
safety policy, not an upstream GPTuner setting. Requested, deployed and
observed values are stored separately. Native block sizes, log alignment,
connection count and dirty-page threshold dependencies are applied before
deployment. The driver waits for online pool resize and checks effective
values before any benchmark. Do not pool results across protocols.

The independent g38 schemas still reload their original snapshots. import.json
tracks bytes read from the SQL dump, not rows committed. A one-use fresh-template
marker is reserved for a verified complete, unused TPC-C restore. Do not create
that marker on a normal run. Optimization attempts include any failed or
unsafe proposals and two confirmations do not cost two additional rounds.

### Continuous dataset protocol

Set GPTUNER_TPCC_MODE=continuous when launching gptbench/official.py to
start a separate state/gpt38stream run. Default snapshot mode retains
upstream reloads. Continuous mode restores the dedicated g38tpcc schema
once, verifies the table set and SF20, then reuses it through both
stages, baselines and confirmations. Each sample still resets the
MySQL configuration, checks effective values, warms up for 30 seconds
and measures for 120 seconds at 10 terminals. Twitter and SmallBank
also use one initial restore per workload. YCSB, TPC-H and JOB keep
their existing datasets. TPC-H and JOB maximize completed queries per
second within the measurement window. Latency is diagnostic only. The 38 knobs, frozen knowledge, SMAC
and confirmation policy are independent of the TPC-C reload mode.

This reproduces the continuous dataset policy of the local DiagTune run.
Transactions accumulate and cache contents can differ between samples.
For comparative results, start every tuner from the same original dump,
use the same protocol, and validate each final configuration on a fresh
copy. Do not compare absolute TPS directly to a different historical seed.

### Transition from the first continuous TPC-C driver

For the live legacy state/gpt38stream/handoff.py process only, launch
gptbench/continue_queue.py with its PID, GPTUNER_TPCC_MODE=continuous
and the same environment as the main driver. The watcher reads local
files only until all 100 TPC-C attempts and the initial Twitter restore
finish. It requests graceful shutdown during the legacy post-import
pause, checks service cleanup and lock release, then starts at the
Twitter baseline using that same unused import. Results stay under
state/gpt38stream. The old manifest is saved at the switch. Do not
use this one-time transition for new runs. Start official.py directly.

### Matched dataset initialization (MySQL)

For new runs, use the continuous driver and preserve the same seed dump,
BenchBase scale, transaction weights, isolation level, durability, concurrency,
warmup, measurement window and confirmation rule across tuners. Do not use
the final mutated schema of one tuner as the starting point of another.
Record the initial baseline for each tuner separately. Never attribute a
change caused by dataset preparation to the optimizer.

The driver analyzes all benchmark tables outside the timed interval after
initialization. It verifies the expected table set, fixed cardinalities,
nonempty variable-size tables, persistent row estimates and a selective
lookup per workload. An empty added_tweets table is permitted on fresh loads.
TPC-H and JOB also require all 22 and 113 templates to EXPLAIN, respectively.
Full scans on analytical queries are legal. Each service restart rechecks
statistics and representative lookups at default settings before applying
a candidate. No indexes are forced and candidate plans are not constrained.
A dataset validation error fails that workload and is reported in failed.json
instead of recording invalid observations as performance. The initial report
is dataset.json. The default plans after restart are in restart-coarse.json
and restart-fine.json. Other MySQL runners can call preflight.check with
the same workload, an output folder, refresh=True and their dedicated schema.

For a clean Twitter re-run after TPC-C, keep completed TPC-C files and
archive any invalid Twitter results separately. With the legacy driver
fully stopped and its configuration restored, use --from-twitter with
GPTUNER_TPCC_MODE=continuous. This requires the existing protected Twitter
snapshot and ownership marker, completed 100-round TPC-C history, and no
remaining active result CSVs. The queue starts a new Twitter baseline and
continues with YCSB, SmallBank, TPC-H and JOB. Check manifest.json's
active_queue field for the actual workload list.
