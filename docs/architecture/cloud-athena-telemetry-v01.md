# C03 — Athena baseline telemetry

Run from the repository root with the C02 smoke test and report retained:

```bash
source artifacts/c02/cloud.env
python benchmarks/experiments/c03_athena_telemetry.py --execute-baseline
```

The script uses AWS CLI v2 and the `LakeDoctor` temporary profile; no Python AWS SDK or Spark session is needed. It validates C02 totals, checks the Free plan and remaining credits (>90 USD), S3 ownership, public access blocks, encryption, workgroup cutoff and output location, then checks the Glue metadata's current snapshot. A second run is blocked by the existing `artifacts/c03` directory. No Iceberg mutation; Athena writes result objects into the existing results prefix. The fixed 15 SELECT queries use the exact C02 snapshot with `FOR VERSION AS OF`, disable result reuse, and rotate five query shapes across three rounds. Each query has a saved idempotency token and execution ID; a failure stops the sequence, and cancellation is attempted if the ID is known. A timeout or lost response cannot guarantee cancellation; inspect Athena history before recovery, do not delete the intent directory. Do not run concurrent maintenance or queries in this workgroup.

Expected aggregates are independently calculated from the C02 generator (long xxhash64 seed 42, modulo 10000 plus 1, ID parity for date, payload length 64). Aggregate equivalence is not proof of full row equivalence. The C02 full EXCEPT ALL validation is separate. Raw API execution responses may contain private resource identifiers; do not publish them unreviewed. The report records scan bytes, engine and total times, results and modeled billing bytes. The latter uses ceiling MiB and a minimum 10 MiB per query, including zero as a conservative modeling assumption; not invoice usage. No regional tariff is assumed. The 1 GiB cutoff is per query, not an aggregate cap, and cancellation may incur charges. Credit balances lag. The experiment is sequential, on one small synthetic fixture, without independent physical replicates or cold-cache controls. Full-file bytes and Athena scan bytes need not agree. Keep the snapshot and all results until C04/C05 are complete.
