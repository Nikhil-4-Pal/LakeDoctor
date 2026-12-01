# LakeDoctor architecture — v0.1.0

[Repository overview](../../README.md) · [Local benchmarks](../benchmarks/benchmark-report.md) · [Cloud validation](../benchmarks/cloud/cloud-validation-report.md)

LakeDoctor is a research and engineering prototype, not a continuously deployed maintenance service. Its read-only advisory pipeline is separate from the explicitly authorized native-rewrite experiments. The diagrams describe the implemented system at the validated local and cloud checkpoint; the AWS resources have since been removed.

## 1. Read-only advisory pipeline

![Snapshot metadata and SQL workload inputs feed a gated economic planner; the output never authorizes execution.](diagrams/advisory.svg)

| Stage | Responsibility | Implementation |
|---|---|---|
| Inspect and collect layout | Committed snapshot diagnostics and file-level key bounds | `src/lakedoctor/diagnostics/`, `commands/collect_layout.py` |
| Persist evidence | Canonical digests, idempotent ingestion of supported reports | `src/lakedoctor/persistence/` |
| Analyze SQL and profile | Restricted typed predicates, coverage, recency weights and observed drift | `src/lakedoctor/workload/` |
| Estimate | Counterfactual layout, candidate full-file bytes and assumed costs | `src/lakedoctor/prediction/`, `economics/`, `advisor/estimation.py` |
| Recommend | Bounded enumeration with at most one action per scope and whole-query billing | `src/lakedoctor/advisor/recommendation.py` |

DuckDB is an evidence store, not an obligatory online serving layer: the command pipeline exchanges JSON reports. The advisor recomputes and validates supplied estimates against their inputs. Unsupported SQL, insufficient coverage, drift or a search bound can cause abstention. The skip alternative is always available.

For a query touching disjoint scopes, apply the signed candidate-byte changes to the complete baseline query estimate *before* rounding and applying the billing floor. Independent rounded savings cannot simply be summed. The planner maximizes modeled net benefit within an integer micro-USD maintenance budget. The separate additive Pareto-DP solver is used for feasibility and byte-budget benchmark comparisons; it is not a general solver for nonadditive billing. See [whole-query recommendation](recommendation-v01.md).

## 2. Native rewrite safety lifecycle

![Explicit sandbox authorization and a fresh fixture precede plan binding, preflight, durable intent, native rewrite and post-commit checks.](diagrams/sandbox.svg)

The M07 sandbox uses a fresh UUID-named local warehouse. A positive advisory plan cannot authorize a rewrite. Each experimental action has its own snapshot-bound plan and full file-metadata digest. A successful commit requires a new plan before another action.

Validation includes schema and record counts, bidirectional `EXCEPT ALL` for exact row-multiset equality, rewrite procedure metrics and unaffected file identities. A failed post-commit check stops further actions; it does **not** imply rollback. Snapshot checks are not atomic compare-and-swap, so exclusive writer access is required. No automated expiration, orphan cleanup or production executor is implemented. See [sandbox execution](sandbox-execution-v01.md).

## 3. Cloud experiment topology

![Local Spark writes Iceberg files to private S3 and registers metadata in Glue. Athena executes pinned-snapshot queries and returns statistics for offline analysis.](diagrams/cloud.svg)

The AWS integration ran in `ap-southeast-2`, with local Spark 4.1.3, Iceberg 1.12.0, Glue Catalog, S3FileIO and Athena engine version 3. Temporary credentials were delegated through a CLI credential-process profile. No persistent Spark cluster was provisioned. The account role was broad; least-privilege execution was not validated.

| Milestone | Experiment |
|---|---|
| C02 | Write and verify a 240,000-row, two-partition Iceberg v2 fixture |
| C03 | Fifteen baseline Athena executions: five query shapes, three repeats each |
| C04 | Force a single native sort of January 1, validate exact equivalence and unchanged January 2, then replay the workload at the new snapshot |
| C05 | Offline scan/candidate calibration and illustrative billing sensitivity; abstain when maintenance cost is unmeasured |
| C06 | Offline evidence consolidation, read-only inventory, manual deletion and separate resource-absence verification |

The 1 GiB query cutoff and Free-plan credit checks were safeguards, not a hard aggregate spend cap. Actual measured scan reduction for the treated selective query was 89.08%, while modeled billable-byte reduction for that query was zero. The overall workload scan reduction was 21.38%. These are controlled synthetic measurements, not production savings or a latency guarantee.

See [cloud maintenance](cloud-maintenance-v01.md), [cloud economics](cloud-economics-v01.md), and [cleanup verification](../benchmarks/cloud/cleanup-verification.json). The historical cloud snapshots were retained during measurement, then removed in closeout. The public summaries do not contain the full private raw execution evidence.

## 4. Reproducibility boundaries

- Offline CI runs the unit suite and M08 frozen core replay without AWS credentials.
- Spark integration CI creates a fresh local sandbox and verifies retained snapshots.
- B01–B06 compare policies retrospectively on one measured physical fixture; they are not independent physical runs per policy.
- C02–C06 are separate, explicitly controlled cloud experiment scripts. They are not run by CI and require separate provisioning to reproduce live.
- A consistent evidence hash detects changes to supplied reports; it does not establish authenticity or independently prove a historical execution.

## Diagram sources

The SVGs are committed for rendering on GitHub; their editable Graphviz DOT sources are in `diagrams/`. Graphviz is optional and is not an application dependency. To regenerate all three from the repository root:

```bash
for f in docs/architecture/diagrams/{advisory,sandbox,cloud}.dot; do
  dot -Tsvg "$f" -o "${f%.dot}.svg"
done
```
