# Qtune

A MySQL 8.0.30+ TPC-C configuration advisor and opt-in DeepSeek online research loop. **This is an experimental implementation, not the original QTune paper.** Run on the same Linux instance as mysqld (cgroup v2). Python 3.10+, PyTorch, git, curl and mysql CLI required. The original qtune.py commands stay read-only. See ONLINE.md before running online.py, which changes global settings temporarily and executes transactions.

## From a clean checkout

```bash
python -m pip install -r requirements.txt
python knowledge.py --fetch
# Set DEEPSEEK_API_KEY in the environment or QTUNE_ENV to a protected file
# with DEEPSEEK_API_KEY (or OPENAI_API_KEY for DeepSeek) and optional OPENAI_MODEL.
# The only remote chat endpoint is api.deepseek.com. QTUNE_MODEL overrides the model.
python qtune.py fit
python qtune.py cluster
python qtune.py recommend
python -m unittest -v
```

The online commands use local MySQL CLI authentication. Optionally set QTUNE_MY_CNF to an absolute path to a protected MySQL defaults file. Run a representative BenchBase TPC-C workload in schema tpcc before collecting digests. The advisor only reads performance_schema, global status/variables, Linux resource files and disk usage. Use a dedicated instance without unrelated workload history. Digest counters are cumulative. For time-bounded estimates use per-window digest deltas supplied in a JSON file.

## Offline and online boundary

* **fit** uses the five public BenchBase procedure sources at the pinned commit. It deduplicates statements and asks DeepSeek for up to four plausible influential knobs per template from a 15-knob MySQL pilot catalog. It needs no historical tuning scores. Batches are cached by input hash. The labels are hypotheses, not measured causal effects. Default fit sends only public benchmark templates and knob names. Optional `fit --include-live-labels` also reads local digests, reuses matching labels and sends unmatched SQL identifier/operator sequences to DeepSeek. Use this opt-in only for approved data. Identifiers can be sensitive.
* A shared non-universal knob gives a positive pair, weighted by inverse-frequency overlap. Disjoint nonempty local sets give weak negatives. If either set is empty, skip the pair. Universal knobs still train the multi-label head. A 512 -> 96 -> 32 MLP uses hashed token/bigram and operator features, cosine contrastive loss and a multi-label classification loss. The training lock and atomic checkpoint prevent repeat fits. There is no automatic retraining. Preserve the entire private state folder. A deliberate new experiment needs a fresh checkout or separate state directory.
* **cluster** loads state/model.pt with weights_only, encodes new SQL digests, and uses cosine average-linkage clustering. The default merge threshold is 0.68 and the cluster count is capped at 5. Adjust with --threshold and --max-clusters. No annotation calls at inference. Model scores are not calibrated probabilities.
* **recommend** runs the same clustering, builds one local policy agent per cluster (up to four concurrently), and aggregates proposals by execution-time share and knob score using absolute log-distance loss. Each report includes numeric values, evidence or reasons to hold. The optional `--local-model MODEL` uses a separately operated OpenAI-compatible chat server at 127.0.0.1:8000/v1 for cluster and global proposals including SQL digests and resource metadata. Default online mode is deterministic, with no chat service. The global policy can reject changes. An optional single-step exploration candidate is NOT a validated performance improvement.
* Both online commands accept `--input samples.json` instead of live digest collection. Recommend still probes the local database. Example input (ps is total elapsed picoseconds, optional counters are sums):

```json
[{"id":"q1","sql":"SELECT i_price FROM item WHERE i_id = ?","calls":100,"ps":120000000,"examined":100,"tmp_disk":0,"sort_merges":0,"no_index":0}]
```

## Resource guardrails

Effective numeric bounds intersect performance_schema.variables_info with current configuration, buffer pool instance/chunk granularity and measured headroom. Memory uses host MemAvailable and the smallest visible finite cgroup allowance minus memory.current. The calculation reserves 25% of available headroom by default and conservatively charges potential session allocations at max_connections, with two simultaneous sort/join/temp operations per connection. Only **incremental growth** is admitted, with no credit for a shrink elsewhere. Disk headroom is measured for data, redo and tmp directories, accounting for shared devices, with a temporary-space reserve per volume. Adjust --reserve, --fanout and --temp-per-session (bytes) based on the workload. These are policies, not measured safety guarantees. A recommendation can be declined if current settings cannot be validated.

Checks include dirty-page low/high ordering and InnoDB I/O capacity ordering. No upward IOPS changes without device calibration. CPU affinity/quota and cgroup io.max are recorded as context, not treated as storage benchmarks. Resource headroom is re-read after coordination. Temp files can exceed estimates, and host activity can change. No quota enforcement, DDL, SET, restart, benchmark or automatic rollout.

Outputs in state/: offline.json, labels/, model.pt, cluster.json, recommend.json. The latter contains current settings, system measurements, per-knob bounds, cluster reports, rejected edits and final config. Capacity values are bytes unless the knob itself is a count, percentage or IOPS value. All outputs and third-party checkouts are ignored by git.

## Research materials

See sources.json for public repositories and exact pins. knowledge.py --fetch obtains their source trees, not external datasets linked by their READMEs. knowledge.py verifies pins, records a file inventory, extracts CATune rule versions with the Python AST and indexes available GPTuner MySQL notes. CATune's rule lists target PostgreSQL and contain alternative policies; none are blindly enforced on MySQL. BenchBase supplies training templates. MCTuner, KnobsTuningEA, Andromeda and DiagTune are reference corpora for comparison, not executable dependencies. Each upstream retains its own license.

The encoder uses template text with weak labels. The online council additionally reads estimates and measured feedback. It does not claim throughput gains, generalization to arbitrary SQL or PostgreSQL support. Validate configurations on an isolated instance before any deployment.
