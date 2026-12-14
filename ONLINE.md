# TPC-C online research protocol

Use the README setup on an isolated, preloaded MySQL database named tpcc. Pre-existing Performance Schema digests are required. Set QTUNE_ENV to a protected DeepSeek environment file outside the repo. QTUNE_MODEL overrides the configured model. The online path uses DeepSeek directly, without any local language-model download. The small PyTorch encoder is trained locally.

```bash
python knowledge.py --fetch
python qtune.py fit
QTUNE_FAST=1 python expand.py
python estimates.py --session '{"sort_buffer_size":393216}' > state/plans.json
python -m unittest -v
# Only on an isolated benchmark instance. Provide a working BenchBase MySQL distribution and XML.
export BENCHBASE_HOME=/opt/dtune/benchbase
export TPCC_CONFIG=/opt/dtune/tpcc.local.xml
python online.py --run-tpcc --seconds 20 --rounds 1 --probe
# Alternative frozen encoder
python online.py --run-tpcc --seconds 20 --rounds 1 --probe --v2
# Replace DIRECTORY with the generated run directory
python report.py DIRECTORY
```

Check the XML uses the same local instance, schema and account as the mysql CLI and one timed phase. Each window launches a fresh Java client. The included bench.py checks the SQL error summary. An optional --wrapper must accept seconds and an output filename and write tps and p95 (ms) lines in the same format. Do not run concurrent clients. Transactions change benchmark data. Global settings are restored after each round, including normal exception paths. Hard kills, loss of MySQL or concurrent administrative changes may prevent restoration. Inspect original.json and pending.json after an interruption. The script never uses SET PERSIST.

## Artifacts and decisions

1. Offline expansion caches DeepSeek weak labels for public BenchBase and JOB SQL. It deduplicates additional templates by identifier signature. The original model.pt remains frozen. The separate alignment-v2.pt is fitted only if missing. No online gradient updates. JOB and other templates are training material only. Weak-label overlap is a proxy for shared knobs. Inspect class imbalance before using v2. Broad labels can merge clusters.
2. estimates.py reconstructs matching public SELECT templates and binds placeholders to 1 for illustration. It uses plain EXPLAIN FORMAT=JSON, optionally after session-only changes in each short-lived connection. It records access, key, estimated rows, flags and cost. Compare only equivalent queries with identical bindings. Missing plans are unknown. Cost units cannot be converted into milliseconds or TPS. No ANALYZE, query replay or global changes in this command. A flat plan cannot rule out buffer, lock or redo effects.
3. Each measurement records per-digest counter differences, status differences, average cgroup cores over wrapper wall time, BenchBase TPS and p95. The group mapping is frozen after baseline. New templates join an overflow cohort. Compare mean latency per call with the current accepted reference. At least 20 calls in both windows and a change beyond ±5% yields faster/slower. Otherwise stable or unknown. Priority is observed statement time share plus excess time of regressing queries divided by total observed statement time. This is a ranking heuristic. Concurrent statement times can overlap.
4. Each group sees every member's observations, operator types, estimated plan features, weak knobs, recent actions and outcomes. DeepSeek returns option, focus, basis and prediction. The program resolves an option to an exact value. Proposals start from the incumbent even after rejection. A repeat increase of the log buffer immediately after a trial with zero log waits is masked. Each call is validated against known IDs. No generated SQL is run. At most three concurrent requests. Stable reference text precedes variable data. Inspect state/api-usage.jsonl for provider-reported cache counts.
5. The coordinator sees per-query changes across clusters, resource budgets, conflicting proposals and feasible combinations of up to two proposals. Shared costs count once. Session memory uses max_connections and operation multipliers. Temporary disk headroom is recomputed for each candidate. CPU is observed, with no per-query quotas. Uncalibrated IOPS changes and buffer pool/redo resizing are excluded. Candidate menus use 0.75x and 1.5x with validated units and live bounds. With --probe a feasible untried candidate is required when available, including exploratory alternatives when all experts hold. Omit --probe to permit early stopping. After the final measurement the agents emit an unevaluated next suggestion.
6. The run keeps an incumbent if TPS improves by at least 2% and p95 increases by at most 5%. These are policy thresholds, not significance tests. History remembers tested configurations and supplies the last three outcomes within this run. There is no learned cross-run attribution. A multi-knob outcome labels the combination only. Each decision JSON contains event, context, queries, estimates, session preview where applicable, expert choices, conflicts, rejected options and the global selection. summary.json gives elapsed seconds, measured best configuration delta and restoration status.

Online requests include hashed template IDs, operation categories, aggregate performance, plan features, hardware budgets, tuning settings and public notes. SQL text, row data and login credentials are excluded from the online payload. Offline labels use public SQL. Keep state/ private. report.py exports a fixed subset without SQL, credentials, free-form responses or server paths.

## Evaluation limits

The short smoke runs test integration only. For effectiveness, restore an identical dataset, warm up, randomize repeated baseline and candidate trials, and compare equal measurement budgets against no clustering, no feedback and a single agent. Report TPS, tail latency, elapsed time, API usage and query regressions. Separate evaluation templates by workload family when assessing the encoder.
