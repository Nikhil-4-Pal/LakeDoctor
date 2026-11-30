# B03: Budget-matched sort-only comparison

## Scope and protocol

Use B01's disposable local fixture and B02's frozen baseline plans. Validate the
fixture, training files, and baseline plan by rebuilding B02. Require the
original main snapshot, the recorded physical totals, complete integer bounds,
no deletes, and spec 0. Do not run concurrently with any other writer.

Before the first rewrite, freeze the uniform layout predictions, exact
byte-budget selections (using the EXP-006 predictor and EXP-007 solver), and
baseline selections. The objective is the sum of candidate full-file bytes
avoided over the training schedule, with one sort per partition and original
compressed input bytes as cost. Because candidate bytes are additive over
disjoint partitions, the original exact solver is applicable; this is not M06's
nonadditive dollar objective. No held-out observations enter policy selection.

Measure the native Iceberg sort of each of the eight partitions once, on the
same B01 table. This advances main and retains the original committed snapshot.
The aggregate measurement input exceeds the per-policy budget by design. Before
each action, verify current snapshot and file identity, persist intent, and
require complete replacement of target files, no changes to other partitions,
matching procedure counts, and exact logical equivalence via bidirectional
EXCEPT ALL. Stop on failure. No snapshot expiration, rollback or cleanup.

Compose each policy's counterfactual layout from original and observed sorted
partitions; evaluate it using the same frozen held-out stable query counts.
The hindsight oracle enumerates feasible subsets with measured outcomes and
held-out counts; it is not a deployable policy. Report signed savings including
full scans and global point queries. Drift replay is deferred to B04.

## Run

From the repository root with the existing Spark environment and dependencies:

```sh
python -m unittest discover -s tests/unit -v
"$SPARK_HOME/bin/spark-submit" --driver-memory 4g \
  --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 \
  benchmarks/experiments/b03_compare_policies.py \
  --fixture artifacts/b01/a75a879c0a9a/b01-fixture.json \
  --baselines artifacts/b02/b02-baseline-plans.json \
  --rewrite-benchmark
```

Retain `artifacts/b03/<run>/b03-frozen-plan.json`, `b03-comparison.json`, and the
per-partition intent/result files. Do not blindly rerun after a rewrite commits;
the stale-snapshot guard rejects an already advanced main. Preserve all
snapshots and evidence. A failed run may have committed earlier operations.

## Limitations

This is a single synthetic fixture, a single observed rewrite per partition,
and offline layout replay rather than independent execution of every policy.
The held-out stable schedule matches training proportions by design. Candidate
full-file bytes are neither physical input bytes nor billed bytes. Rewrite input
is a budget proxy; times are descriptive and not fair runtime comparisons.
Uniform key predictions can be inaccurate under skew. No production savings,
latency improvement, statistical generalization, concurrent execution, or
atomic preflight/commit guarantee is established. Native Spark validation must
be executed locally; dependency-free tests do not validate the SQL runtime.
