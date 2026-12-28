# Paired MySQL measurements for the three replacement workloads

Run from the Qtune root with the existing provisioned AgentTune and GPTuner environments.
The historical TPC-C and SmallBank results are outside this queue.
Use the same environment exports as paired_start.sh and run gptbench/paired_setup.py
once on a fresh pair of schemas. Start with bash gptbench/paired_start.sh.
The launcher checks the exclusive DB lock and any outstanding binlog archival.
Status is in state/paired60/status.json. Each method/workload folder contains
rounds.csv, history.jsonl and, after final controls, validated.json.

The adapter uses MySQL 8 and the existing DiagTune durability profile, common
cold buffer pool restarts, DeepSeek Flash, 60 candidate slots plus a separate
three-trial default per method. GPTuner uses the official 38-knob intersection,
30 coarse (10 initial) and 30 fine. AgentTune uses its existing top-2 beam
and three recommendations per parent. The optimizers retain separate search
policies and knob spaces. Candidate repeats count toward wall time, not slots.
A new record is confirmed by the median of three attempts. At the end we
measure the winner and default three times each. Never treat penalties as
database measurements. Compare validated gains alongside absolute metrics
and control drift. No result is filtered based on improvement.

YCSB: 100,000 initial rows, restored from a private seed for each measurement.
16 clients, SERIALIZABLE, 50/5/15/10/10/10, warmup 15s, requested duration 60s.
This BenchBase build includes warmup in Goodput. Use timed request count
over the actual window only if errors, aborts and retry counters are empty.
TPC-H: SF0.1, one client, 15s warmup and 60s timed completions on 22 MySQL queries.
Minimize pooled P95 ms, report QPS. AgentTune maximizes 1000/P95.
JOB: no matching archived PostgreSQL specification. Run all 113 SQL queries
once using ten deterministic partitions after warmup. Report 113 / makespan
including the slowest queries. Neither analytical test mutates benchmark rows.
Read-only analytical statements have a 600s per-statement guard.
The study controls selected factors from the host5 experiments. Do not pool
these results with the historical PostgreSQL results or with prior MySQL runs.
