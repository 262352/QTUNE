"""Review allocation only. No filtering, scoring or selection of configurations.

Copyright 2026 The When Debate Helps Contributors
SPDX-License-Identifier: Apache-2.0
Modified for Qtune: adapt _greedy_coverage to binary mechanism coverage,
distribute all candidates among reviewers and avoid self-review when possible.
Upstream src/when_debate_helps/selection.py at 899b2834acd13f7b3298eb88233d39ab419d7a15
https://github.com/neo1zh/when-debate-helps
License in LICENSE-when-debate-helps.txt.
"""
import random


def allocate(pool, names, seed):
    if not names:
        raise ValueError("no reviewers")
    rng = random.Random(seed)
    profiles = {k: set(c['mechanisms']) for k, c in pool.items()}
    examples = sorted(set().union(*profiles.values()))
    current = {key: 0 for key in examples}
    remaining = set(profiles)
    assignments = {n: [] for n in names}
    steps = []
    while remaining:
        scored = {}
        for candidate_id in remaining:
            new_values = [max(current[key], int(key in profiles[candidate_id])) for key in examples]
            scored[candidate_id] = sum(new_values)
        objective = max(scored.values())
        winner = rng.choice(sorted(k for k,v in scored.items() if v == objective))
        reviewers = [n for n in names if n not in pool[winner]['support']] or names
        shortest = min(len(assignments[n]) for n in reviewers)
        reviewer = rng.choice(sorted(n for n in reviewers if len(assignments[n]) == shortest))
        assignments[reviewer].append(winner)
        previous = sum(current.values())
        for key in examples:
            current[key] = max(current[key], int(key in profiles[winner]))
        steps.append(dict(candidate=winner, reviewer=reviewer, new_families=objective-previous))
        remaining.remove(winner)
    return assignments, steps
