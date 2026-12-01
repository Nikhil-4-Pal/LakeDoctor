# LakeDoctor

**Workload-aware maintenance advisor for Apache Iceberg lakehouses.**

LakeDoctor evaluates whether an Iceberg table should be maintained, which partitions to target, and whether the expected benefit justifies the rewrite. It combines snapshot metadata, SQL workload analysis, file-layout prediction, scan-cost modeling and budget-constrained planning with controlled native Iceberg maintenance experiments.

**Python · PySpark · Apache Iceberg · DuckDB · SQLGlot · Amazon S3 · AWS Glue · Amazon Athena · GitHub Actions**

> Research and engineering prototype, v0.1.0. Economic recommendations are read-only; native rewrites require explicit experimental authorization. No AWS account is required for the local demonstration.

## Results at a glance

| Result | Evidence |
| --- | --- |
| **89.08%** lower Athena-reported scan bytes for a selective query | 9,217,790 → 1,006,338 bytes after sorting one partition |
| **21.38%** lower total Athena-reported scan bytes | 153,950,976 → 121,038,987 bytes across matched 15-query workloads |
| **240,000** cloud fixture rows preserved | Bidirectional `EXCEPT ALL`; zero logical row differences |
| **1.44 million** rows in local benchmark | Eight native partition sorts; 136 → 87 active files |
| **315** local policy evaluations | 45 retrospective workload/budget settings, seven policies including a hindsight oracle |
| **236** passing unit tests | Offline replay and separate Spark integration CI jobs passed at the cloud-validation checkpoint |

These results come from controlled synthetic experiments, not production workloads. The AWS experiment measured scan telemetry, not realized dollar savings. See the [local benchmark report](docs/benchmarks/benchmark-report.md) and [cloud validation report](docs/benchmarks/cloud/cloud-validation-report.md).

## Why LakeDoctor?

File-count thresholds can identify fragmented partitions, but fragmentation alone does not determine the value of maintenance. A frequently filtered partition may benefit from sorting even when another partition has more small files. Conversely, a technically successful rewrite may have no economic value if query billing is already at its minimum.

LakeDoctor separates three questions:

1. **Physical health:** Which committed files and partitions are candidates for maintenance?
2. **Workload and economics:** Which changes are likely to reduce query scans enough to justify their cost, given workload uncertainty and a maintenance budget?
3. **Correctness:** Can a native rewrite preserve the logical contents and respect the intended partition scope?

The advisor can recommend a hypothetical positive-benefit plan, skip maintenance, or abstain when evidence is insufficient. It does not execute economic recommendations against production tables.

## Architecture

```mermaid
flowchart TD
    I[Iceberg snapshot and file metadata] --> D[Snapshot-bound diagnostics]
    Q[SQL statements and timestamps] --> W[SQL analysis and workload profiling]
    D --> DB[(DuckDB evidence store)]
    W --> DB
    D --> E[File-layout and scan-cost estimation]
    W --> G{Coverage and drift gate}
    G -->|Eligible| E
    G -->|Unreliable| A[Abstain]
    E --> P[Bounded exact budget planner]
    P --> R[Read-only recommendation or skip]
    X[Explicit experimental authorization] --> N[Native Iceberg rewrite]
    N --> V[Snapshot and logical equivalence validation]
    V --> B[Benchmark evidence]
    T[Athena scan telemetry] --> B
    B --> C[Offline economic calibration]
```

The recommendation path and execution path are deliberately separate. The local sandbox validates native bin-pack and sort procedures on a fresh fixture. Separate AWS experiments use local Spark, S3-backed Iceberg tables, Glue Catalog and Athena; the cloud sort is explicitly forced for measurement rather than automatically selected by the advisor.

## Engineering capabilities

| Component | Implementation |
| --- | --- |
| Metadata diagnostics | Snapshot-bound file counts, compressed bytes, partition health and conservative eligibility checks |
| Persistence | DuckDB evidence storage, immutable report hashes and idempotent ingestion |
| SQL analysis | SQLGlot-based typed predicates for restricted single-table queries; unsupported statements are explicitly rejected |
| Workload profiling | Recency weighting, coverage checks and Jensen–Shannon divergence for observed workload drift |
| Layout prediction | Conservative range-overlap pruning, idealized uniform sorting and separate sample-assisted feasibility experiments |
| Economics | Per-query minimum billing and rounding, signed benefits, maintenance and retained-storage assumptions |
| Budget planning | Exact sparse Pareto DP for additive disjoint candidates; bounded enumeration for combined whole-query billing |
| Safety validation | Explicit opt-in, snapshot and plan checks, scoped native rewrites, audit evidence, exact multiset equivalence |
| Cloud validation | Real Athena scan telemetry, controlled before/after comparison, retrospective calibration and verified resource cleanup |

## Quickstart — no cloud credentials required

Run from the repository root in a Python 3.12 environment. These commands are for macOS/Linux; the Spark demonstration additionally requires Java 17 and Maven dependency access.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install -e .
python -m pip check
lakedoctor --help
```

### 1. Replay the offline evidence

```bash
python -m unittest discover -s tests/unit -v
python scripts/m08_replay.py
```

Expected at the current checkpoint: `Ran 236 tests`, `OK`, and `M08 OFFLINE REPLAY PASSED`. The replay uses committed synthetic evidence, regenerates SQL and workload reports, verifies idempotent persistence and reproduces estimates and recommendations. It does not contact AWS or rewrite a table.

### 2. Inspect a real recommendation without executing it

The following uses frozen local benchmark evidence and illustrative tariffs. It regenerates the economic plan from the original inspection, layout, workload profile and estimate.

```bash
mkdir -p artifacts
DEMO_DIR="$(mktemp -d artifacts/readme-demo.XXXXXX)"
lakedoctor recommend \
  --inspection tests/fixtures/replay/m01-before.json \
  --layout tests/fixtures/replay/m05-layout.json \
  --profile tests/fixtures/replay/m04-stable.json \
  --tariff configs/exp005_tariffs.json \
  --estimate tests/fixtures/replay/m05-stable.json \
  --budget-micro-usd 1250000 \
  --output "$DEMO_DIR/recommendation.json"
cat "$DEMO_DIR/recommendation.json"
```

The unscaled fixture produces a skip decision: estimated benefits do not cover the assumed maintenance costs. The budget is in integer micro-USD ($1.25 in this example), not an AWS spending authorization.

### 3. Run a fresh local Spark/Iceberg sandbox

Install Java 17 and set `JAVA_HOME` to its installation if needed. For example, on macOS with Homebrew OpenJDK 17:

```bash
export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
```

Then run:

```bash
python -m pip install -e '.[spark]'
export SPARK_LOCAL_IP=127.0.0.1
export SPARK_HOME="$(python -c 'import os, pyspark; print(os.path.dirname(pyspark.__file__))')"
lakedoctor validate-sandbox \
  --advisory-plan tests/fixtures/replay/m06-scaled.json \
  --execute-sandbox
```

The command creates its own disposable local fixture, rejects the advisory plan as execution authorization, then tests explicit sandbox-only bin-pack and sort actions. Expected final output: `M07 SANDBOX EXECUTION VALIDATION PASSED`. The supplied scaled plan is hypothetical evidence, not a profitable real-world action.

To inspect a specific retained sandbox snapshot report, replace the placeholder with the report path printed by the command:

```bash
python scripts/m08_verify_execution.py <report-path> --inspect
```

The local sandbox uses Spark 4.1.3, Iceberg 1.12.0 and a 4 GiB Spark driver. No external AWS services are used by this demonstration.

## CLI reference

| Command | Purpose |
| --- | --- |
| `inspect` | Read-only committed Iceberg snapshot diagnostics |
| `store` | Ingest, list and compare metadata inspections |
| `analyze-sql` | Extract supported typed SQL predicates |
| `profile` | Workload coverage, recency and drift profiling |
| `collect-layout` | Snapshot-bound file metadata for supported layouts |
| `estimate` | Independent counterfactual maintenance estimates |
| `recommend` | Combined whole-query billing and bounded budget planning |
| `validate-sandbox` | Native rewrite validation on a fresh disposable fixture |

Use `lakedoctor COMMAND --help` for command options. Cloud experiments are separate scripts under `benchmarks/experiments/`, not automatic AWS deployment commands.

## Benchmark evidence

### Local comparative benchmarking (B01–B06)

The fixture contains 1.44 million synthetic records across eight identity-date partitions with uniform and skewed customer-ID distributions. Native Spark sorting was measured once for each disjoint partition. Policy decisions were evaluated using measured layouts under common compressed-input-byte budgets.

At a 15 MiB maintenance input budget on the stable workload:

| Policy | Candidate-byte reduction |
| --- | ---: |
| No maintenance | 0.00% |
| Threshold-based | 26.68% |
| Largest-first | 27.18% |
| Frequency-first | 27.93% |
| LakeDoctor uniform predictor + exact planner | 27.93% |
| Hindsight oracle | 27.93% |

LakeDoctor ties the frequency baseline and the hindsight oracle in this setting; it does not universally outperform simpler policies. Under abrupt drift, its frozen selection achieved only 7.56% reduction versus 35.43% for threshold-based selection and 36.05% for the hindsight oracle. Observed drift can trigger abstention; it does not predict an unseen future change.

Across the 45 workload/budget settings, the exact predicted planner won/tied/lost against frequency-first in **20/24/1** settings and against density-greedy in **5/33/7**. These are dependent retrospective replays of one physical fixture, not independent trials. An exact predicted objective does not guarantee an optimal observed outcome.

[Detailed local report](docs/benchmarks/benchmark-report.md) · [Consolidated JSON](docs/benchmarks/b06-summary.json) · [Budget sweep CSV](docs/benchmarks/budget-sweep.csv) · [Prediction probes CSV](docs/benchmarks/prediction-probes.csv)

### AWS cloud validation (C01–C06)

Local Spark wrote a 240,000-row Iceberg v2 fixture to S3 using Glue Catalog. Athena engine version 3 executed five query shapes, each repeated three times before and after a native sort of one partition. The other partition served as an untreated comparison. The experiment retained the original snapshot during measurement and verified exact logical equivalence.

| Query shape | Athena scan before (bytes) | Athena scan after (bytes) | Reduction |
| --- | ---: | ---: | ---: |
| Full scan | 17,834,710 | 17,488,524 | 1.94% |
| Partition scan | 8,920,798 | 8,574,612 | 3.88% |
| Selective, treated partition | 9,217,790 | 1,006,338 | **89.08%** |
| Selective, untreated partition | 9,211,079 | 9,211,079 | 0.00% |
| Global point lookup | 6,132,615 | 4,065,776 | 33.70% |
| **Total across 15 runs per layout** | **153,950,976** | **121,038,987** | **21.38%** |

Active files decreased from 24 to 20. The targeted partition decreased from 12 to 8 files; the untreated partition was unchanged. Median engine time for the treated selective query changed from 687 to 702 ms, so a latency improvement is not established.

[Cloud validation report](docs/benchmarks/cloud/cloud-validation-report.md) · [Consolidated JSON](docs/benchmarks/cloud/c06-summary.json) · [Query comparison CSV](docs/benchmarks/cloud/cloud-query-comparison.csv) · [Cleanup verification](docs/benchmarks/cloud/cleanup-verification.json)

### Why scan reduction is not cost reduction

For the selective treated query, candidate-file bytes fell by 88.78% and Athena scan bytes by 89.08%, but modeled billable bytes did not change. Both query layouts fell below the modeled 10 MiB billing floor. Across the complete measured workload, modeled billable volume fell only 1.72% (174 → 171 MiB).

Using an illustrative $5/TiB scan tariff, gross modeled savings were approximately **$0.00001431** for the 15-query comparison. Actual maintenance costs were not measured, so the cloud economic analysis returned `abstain_unmeasured_incremental_cost`.

A retrospective per-query scan/candidate-byte ratio reduced mean absolute prediction error from 1,238,750.6 to 138,464 bytes across five query shapes. This used the measured post-rewrite file layout and is not a prospective forecast or evidence of out-of-sample generalization.

## Repository layout

```text
src/lakedoctor/             Core application and unified CLI
  diagnostics/              Snapshot health checks
  persistence/              DuckDB evidence storage
  workload/                 SQL, telemetry and workload profiling
  prediction/               File-layout estimation
  economics/                Query and maintenance cost models
  planner/                  Budget optimization
  advisor/                  Estimation and recommendation
  execution/                Sandbox execution safeguards
  benchmarking/             Local comparative benchmarking
benchmarks/experiments/     Feasibility, local and cloud experiments
benchmarks/fixtures/        Synthetic SQL and workload inputs
configs/                    Schemas and illustrative tariff configuration
scripts/                    Replay and validation utilities
tests/unit/                 Unit tests
tests/fixtures/replay/      Frozen synthetic core replay evidence
docs/architecture/          Technical design and constraints
docs/benchmarks/            Published benchmark summaries
.github/workflows/          Offline and Spark integration CI
```

## Safety, reproducibility and limitations

- Restricted SQL and identity partition support; no general-purpose SQL optimizer or arbitrary partition-spec evolution support.
- File-size and range estimates are proxies. Uniform-layout assumptions perform worse on skewed data; uncertainty is not a calibrated confidence interval.
- Local policy comparisons use one physical fixture and additive counterfactual layouts. Cloud validation uses one small fixture, one scoped sort, and sequential repetitions, not randomized independent trials.
- Economic estimates use illustrative tariffs and modeled billing units. Actual invoice savings, request/egress costs and local compute costs are unverified.
- Snapshot checks are not an atomic preflight-to-commit compare-and-swap. Exclusive writers are required; no automatic rollback is provided. Production concurrency and least-privilege cloud IAM are not validated.
- Cloud resources were removed after validation, as recorded by the separate cleanup verification. Historical cloud snapshots are no longer queryable. Original raw cloud evidence is retained privately; public summaries are not a complete live-cloud replay bundle.
- CI checks offline core replay and a fresh local Spark sandbox. It does not reproduce the entire historical cloud benchmark or provision AWS resources. CI status reflects the validated checkpoint, not a guarantee for future commits.

See [architecture notes](docs/architecture/) for the design rationale and experimental procedures and [development history](DEVELOPMENT_HISTORY.md) for the earlier local-prototype README. Do not run cloud write or cleanup scripts against production or shared resources.
