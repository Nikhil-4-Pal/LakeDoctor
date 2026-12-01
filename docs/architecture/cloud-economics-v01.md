# C05 — Measured scan economics and retrospective calibration

C05 is read-only offline evidence replay. It validates the C02 fixture, C03 baseline and C04 comparison, including canonical JSON hashes, compact layouts, native rewrite metrics, unchanged control metadata, pinned SQL, execution IDs, aggregate results and all recorded summaries. Raw S3 paths and query API responses remain local to the original experiments. Compact layout equality cannot independently prove file identity; C04's original live checks establish that reported property.

## Method

- Compute per-query candidate-byte and Athena scan-byte differences, without clipping regressions.
- Fit the ratio of baseline scan bytes to baseline candidate bytes separately for each of the five query shapes. Transfer that ratio to the *observed* post-sort candidate layout. Compare absolute errors with raw candidate bytes. This is retrospective calibration, not a pre-rewrite prediction or independent test. Ratios may exceed 1 because the quantities are different measurements.
- Preserve C03's per-execution 1 MiB rounding and 10 MiB minimum proxy. Use illustrative $5/TiB and $0.025/GiB-month rates, not invoice data or a verified Sydney tariff. AWS pricing reference: https://aws.amazon.com/athena/pricing/ and https://aws.amazon.com/s3/pricing/ . Gross query savings exclude other charges.
- Model four explicit workload mixes, two retention assumptions (7 and 30 days), and three assumed total incremental non-data-storage costs ($0.01, $0.10, $1.00). These are 24 sensitivity scenarios, not observed costs. For a fixed 30-day horizon, incremental data storage versus retaining the original layout is `(new_bytes * overlap_days + (new_bytes - old_bytes) * remaining_days) * rate / (2**30 * 30)`. Old data must still be retained until cleanup is separately authorized; 7-day expiration is hypothetical.
- Break-even cycles are the ceiling of fixed horizon cost divided by gross scan savings per workload cycle, with null when savings are nonpositive. The number is not a time forecast. Actual net benefit is null because request, egress, local compute, validation and metadata charges are not measured. No AWS calls or writes are made.

Run from repository root:

```bash
python benchmarks/experiments/c05_cloud_economics.py
```

Output: `artifacts/c05/c05-economics.json` (exclusive creation). No new dependencies. Keep the existing C02–C04 artifacts; do not rerun the native rewrite.
