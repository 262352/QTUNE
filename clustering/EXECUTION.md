# Qtune execution protocol

The production entry point is coop10.py. It targets an isolated MySQL instance on host4 and restarts MySQL. It requires the existing BenchBase fixture, DTune ranges and preflight settings, local knob inventory, and an external DeepSeek credential file. Never commit these assets. The offline unit suite does not run a benchmark.

## Evidence and hypotheses

Query clusters, transaction and resource specialists propose feasible changes with a locally observable prediction. Each reviewer responds to a rotating peer and submits a configuration using any compatible candidates. The coordinator receives reviewed settings, alternatives and objections and can revise the selected values. Neither the number of settings nor the number of votes determines selection. Only the final plan needs a workload impact chain.

The argument graph is an independent adaptation of the support and attack idea in [ARGORA](https://arxiv.org/abs/2601.21533). There is no imported ARGORA code, quantitative semantics or counterfactual scoring. Measured metrics anchor claims. The graph records cited objections, responses and unresolved links. An edge records a stated argument or prediction, not a causal estimate. A measured outcome belongs to the whole configuration relative to the incumbent.

## Results

Use rounds.csv for TPS and percentage gain over round zero. In rounds.sqlite3 the records table is keyed by round and kind. Decision i proposes the settings measured in round i+1. The outcome edge is added after measurement. Legacy decisions have no reconstructed evidence graph. No external model is needed to read these records.

    SELECT round, kind, length(payload) FROM records ORDER BY round, kind;

From the repository root run tests with:

    PYTHONPATH=.:clustering python -m unittest discover -s clustering
    python -m unittest test_qtune

## Review assignment

review_coverage.py adapts the greedy coverage routine from Zhao et al.,
[When Debate Helps](https://arxiv.org/abs/2610.04686), under Apache 2.0.
It distributes checks of different knob families, retaining every candidate.
An assignment is a request to inspect a claim, never a vote for it. The
argument graph records candidates for which no valid annotation was returned.
The upstream selection objective was defined for agent profiles. Here coverage
is over mechanism labels and makes no claim about the probability of a TPS gain.
