# B04: retrospective workload drift stress test

B04 verifies B01–B03 report bindings, reproduces baseline and prediction choices, reconciles file summaries and snapshot chains, and independently replays the stable outcome. It does not access Spark or mutate a table. File paths/records and original file fingerprint cannot be independently reconstructed from B03's compact range layouts; the frozen-plan digest binds the recorded fingerprint, not a new attestation of it.

## Protocol

Use the B01 query catalog, 15 MiB original compressed rewrite-input budget, original layouts, frozen uniform predicted layouts and B03 measured native-sort layouts. Decisions are generated from the fixed synthetic history only, then evaluated against held-out counts. Four alternative scenarios restart from the same original snapshot and budget; they are not a chronological series of actual maintenance actions.

- Stable: unchanged history and stable held-out distribution.
- Abrupt drift: unchanged history followed by the frozen reversed-popularity holdout.
- Observed shift: original baseline and a recent history with reversed scoped-query IDs.
- Settled shift: both historical windows with reversed scoped-query IDs.

The last two histories are constructed retrospectively from the original training schedule, preserving timestamps and event counts. Their distributions deliberately match the drift holdout, but IDs and windows are distinct. This is a controlled stress test, not independent evidence of predictive performance. No future queries enter the planning counts. No claim of preregistration: the physical outcomes were available before B04 design.

Use the original M04 profiler (7-day windows, 3-day half-life, 0.2-bit drift threshold) on validated fixed-catalog signatures. Compare frozen B03 policies, recent-frequency baseline, pooled/raw recent/recency-weighted exact byte-budget plans, and a gated recency plan that selects nothing on abstention. Recency weights are rounded to integer millionths before the additive solver. Compare all against the exhaustive hindsight oracle on measured layouts; oracle is never an input to a policy. Regret is oracle avoided candidate bytes minus policy avoided candidate bytes. Oracle fraction is undefined when oracle gain is zero.

Abstention trades opportunity for caution; it is not inherently better. An abrupt future change is not detectable from unchanged history. No cloud cost, latency, new native rewrites, adaptation overhead or cumulative spending measured.
