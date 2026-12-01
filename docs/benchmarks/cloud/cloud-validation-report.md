# LakeDoctor — AWS cloud validation

## Scope

Local Spark 4.1.3 and Iceberg 1.12.0 (format v2) wrote a synthetic, two-partition table to S3 using Glue Catalog in `ap-southeast-2`. Athena engine 3 executed five query shapes three times per snapshot, with result reuse disabled during the original runs. A native sort rewrote only P1; P2 was retained as a comparison.

## Physical evidence

- 240,000 records; 0 missing and 0 extra rows in bidirectional EXCEPT ALL.
- 24 → 20 active files; 17,868,878 → 17,518,122 active compressed bytes.
- Native sort procedure: 14.47 seconds (local compute, not cloud compute).
- Original snapshot retained at measurement; P2 unchanged.

## Athena results

| Query | Candidate bytes before → after | Scan bytes before → after | Scan reduction | Modeled billable reduction | Median engine ms before → after |
|---|---:|---:|---:|---:|---:|
| full | 17,868,878 → 17,518,122 | 17,834,710 → 17,488,524 | 1.94% | 5.56% | 706 → 666 |
| partition | 8,937,882 → 8,587,126 | 8,920,798 → 8,574,612 | 3.88% | 0.00% | 691 → 706 |
| narrow_p1 | 8,937,882 → 1,003,042 | 9,217,790 → 1,006,338 | 89.08% | 0.00% | 687 → 702 |
| narrow_p2 | 8,930,996 → 8,930,996 | 9,211,079 → 9,211,079 | 0.00% | 0.00% | 953 → 736 |
| global_point | 17,868,878 → 9,934,038 | 6,132,615 → 4,065,776 | 33.70% | 0.00% | 976 → 691 |

Across 15 executions per snapshot, Athena-reported scan volume declined 21.38%; modeled billable volume declined 1.72%. All query aggregates matched. Selective P1 had lower scan volume but did not improve median engine time; the untreated P2 scan volume was unchanged.

## Economics

At the illustrative $5/TiB tariff and binary 10 MiB minimum / 1 MiB rounding, gross modeled query savings were $0.00001430511474609375. Actual incremental maintenance cost and net benefit were not measured. Decision: `abstain_unmeasured_incremental_cost`.
Retrospective baseline-ratio transfer onto observed post-sort layouts reduced mean absolute error by 88.82% over five query shapes. This is not prospective validation.

Break-even examples (30 days, seven-day old-file retention, $0.01 assumed other incremental cost):

| Mix | Queries to break even |
|---|---:|
| equal_five_queries | 10,530 |
| selective_p1_only | No finite break-even |
| full_only | 2,106 |
| hot_selective | 212,706 |

## Limits and reproducibility

- Credit reporting can lag; no measured cost claim.
- Local compute; one synthetic fixture.
- C02 was an integration-only experiment; Athena queries and maintenance were subsequently performed in C03 and C04.
- One synthetic fixture; aggregate checks are not full row equivalence.
- Athena reported scan bytes are not S3 transfer metrics or invoice charges.
- Billing proxy assumes 1 MiB rounding and 10 MiB minimum per query, not a verified bill; no price applied.
- Credit reporting can lag; no hard aggregate spending cap.
- Three sequential repeats; no cold-cache or independent physical replication claim.
- Single synthetic fixture; one scoped sort; sequential before/after without independent replication.
- Candidate bytes are a metadata proxy; Athena scan bytes are not invoice or S3 transfer measurements.
- Billing proxy is unchanged from C03, not verified charges.
- Local Spark compute; no cloud compute pricing claim.
- No atomic preflight-to-commit CAS; exclusive writer required; no automatic rollback or cleanup.
- One synthetic fixture and five query shapes; ratio transfer is retrospective and unvalidated out of sample.
- No actual invoice, request counts, egress, local compute cost, metadata or validation cost measurements; scenario other cost is an assumption covering all incremental non-data-storage costs, not a measured expense.
- Data-only storage model assumes old files are removed after hypothetical retention; no deletion is authorized.
- Fixed 30-day horizon and repeatable scan volumes assumed; no workload forecast.
- C03/C04 billing proxy uses binary units; no verified invoice arithmetic.
- Offline evidence checks cannot independently prove live AWS execution or original file identities.

- This report is a deterministic offline replay of C02–C05 summaries, not a fresh AWS execution. Original execution IDs, account IDs, bucket names and raw responses are excluded from this report. Keep original evidence privately.
- Resource cleanup subsequently passed all four checks in cleanup-verification.json. Actual invoice costs remain unverified.

Replay: `python benchmarks/experiments/c06_cloud_closeout.py --report` (requires original C02–C05 reports in `artifacts/`).

Evidence digests (canonical JSON SHA-256):

- fixture: `212f60efb6194bcf951313f670ac37c3c08317d6ebf10d5dab9e2dfa3ec8df34`
- baseline: `e0f4e3e06a1124887352ba005a79b1778aa189563fa7759285219cc7d2f9377e`
- comparison: `3d4082589c58151f0301669b87d692377496f168834144644b14238ab5e11730`
- economics: `c3a474552cc80cbd21ce74e530036e9ed210a0c3b225cbe12e39b698fcdd427c`
