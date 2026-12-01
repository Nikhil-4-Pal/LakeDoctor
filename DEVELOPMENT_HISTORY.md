# LakeDoctor

A workload-aware, explainable maintenance advisor for Apache Iceberg. It combines snapshot metadata, restricted SQL analysis, workload reliability gates, counterfactual file-layout predictions and budget-constrained whole-query scan-cost estimates. It can choose **skip**, **abstain**, or a positive hypothetical scenario. Economic plans are not executable.

## Architecture

```mermaid
flowchart LR
    I[Iceberg snapshot metadata] --> D[Diagnostics]
    D --> S[(DuckDB)]
    Q[SQL statements and timestamps] --> W[Workload profiles]
    W --> S
    W --> E[Physical and economic estimates]
    I --> E
    E --> P[Bounded exact planner]
    P --> R[Read-only recommendations]
    X[Explicit sandbox opt-in] --> N[Native Iceberg rewrite]
    N --> V[Exact logical validation and audit]
```

## Setup

Python 3.12 recommended. For Spark commands, install Java 17 and allow Maven access for the pinned Iceberg runtime. Create a virtual environment, then run:

```bash
python -m pip install -r requirements.txt
python -m pip install -e '.[spark]'
python -m pip check
lakedoctor --help
```

The existing requirements file pins the validated environment; the package declares core Python dependencies and a Spark extra. No AWS account is needed for local validation. Spark commands use the current interpreter and `spark-submit` with the pinned Iceberg 1.12.0 runtime; set `SPARK_HOME` explicitly if needed.

## Reproducible local demonstration

```bash
python -m unittest discover -s tests/unit -v
python scripts/m08_replay.py
lakedoctor validate-sandbox --advisory-plan tests/fixtures/replay/m06-scaled.json --execute-sandbox
```

The replay uses committed synthetic evidence, creates a temporary database, checks idempotency, regenerates SQL/workload reports and independently reproduces four estimates and five plans from frozen inputs. It does not rewrite any table. The sandbox command creates a unique local warehouse and audit directory under the working directory, not the package installation directory. To verify its retained snapshots, run `python scripts/m08_verify_execution.py <report-path> --inspect`.

## CLI

| Command | Purpose |
| --- | --- |
| `inspect` | Snapshot-bound read-only diagnostics |
| `store` | Ingest, list and compare inspections |
| `analyze-sql` | Conservative typed SQL constraints |
| `profile` | Recency, coverage and drift; optional DuckDB persistence |
| `collect-layout` | Bounded file metadata for declared identity-date fixtures |
| `estimate` | Counterfactual independent candidate economics |
| `recommend` | Budget-constrained combined query billing |
| `validate-sandbox` | Explicit opt-in native rewrite on a new disposable fixture |

Use `lakedoctor COMMAND --help` for options. Original scripts are retained for compatibility with experiment instructions. The packaged adapters use the same core modules.

## Evidence from local runs

| Experiment | Observation |
| --- | --- |
| EXP-001 | 48 to 4 files; 120,000 rows preserved |
| EXP-002 | 95.07% lower candidate-file bytes for a narrow filter after sort versus bin-pack |
| EXP-003 | Workload-aware targeting improved stable replay; drift reversed the advantage |
| EXP-006 | Sample-assisted normalized mean absolute candidate-byte error 1.49% across three synthetic distributions |
| EXP-007 | Exact additive reference matched exhaustive solutions in 200 generated cases |
| M06 | Combined-plan billing corrects nonadditive estimates; positive result only under hypothetical scaling |
| M07 | 24 to 12 active files; 240,000 rows preserved; 81.11% lower candidate bytes in sorted partition for IDs 100–200 |

Candidate bytes are full-file metadata proxies, not observed physical I/O or cloud bills. Results are local synthetic experiments, not production benchmarks. The frozen release fixtures include synthetic literals, hashed file identifiers and local snapshot IDs; do not add confidential production reports.

## Scope and limitations

This is a local prototype, not an automated cloud maintenance service. It supports restricted single-table SQL, an explicitly declared identity partition model, bounded metadata collection, illustrative tariffs, and bounded exact search (100,000 combinations). Uniform sorting estimates are not calibrated confidence bounds. Scaled economics hold maintenance compute assumptions fixed. The executor is isolated from economic recommendations and supports only a disposable single-writer local fixture. Preflight snapshot checks are not atomic with the native commit, and failed post-commit validation stops subsequent actions but does not automatically roll back. No cloud savings or production concurrency guarantees are claimed.

See `docs/architecture/` for design details. CI includes offline replay and a fresh Spark/Iceberg sandbox integration job. CI status must be confirmed by actual workflow runs.
