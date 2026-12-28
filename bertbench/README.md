# DB-BERT pilot adapter (offline smoke tested, not measured)

Use the checkout https://github.com/itrummer/dbbert at 120a61c60f3679589bc89373a3edad71f70d73df under sources/dbbert.
The worker runs upstream DocCollection on demo_docs/mysql100, NlpTuningEnv, ParameterExplorer and A2C.
Model dependencies run separately from the database harness. Use Python 3.11, system torch 2.5.1 and the local state/dbbert50/env plus the listed dependencies.
The author models must be available in state/dbbert50/hf. Offline mode does not download missing weights.
Offline test: HF_HUB_OFFLINE=1 state/dbbert50/env/bin/python bertbench/test_offline.py
It uses synthetic language scores and a fake database, and does not establish any actual database result.

The pilot (bash bertbench/start.sh) exclusively locks the test service. Use only on the prepared experimental server with no other queue active and enough disk for binary logs.
It uses the same benchmark driver, held configuration, scratch schemas, 10 clients and 30/120 second windows as AgentTune.
It changes the source time cutoff to 50 successful candidate replays per workload, using TPS or analytical QPS, not DiagTune's TPS/p95.
The bounded numeric subset and 8 GiB reference budget are adapter choices; not equivalent to the original server variable API.
The model's automatic device selection falls back to the CPU if CUDA is unavailable.
Check the full scratch schema, disk and hardware state before first live execution. Does not resume partial runs.
