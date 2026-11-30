# B06: consolidated evidence reporting

The CLI consumes B01 fixture and its frozen inputs, B02 plans, the B03 comparison and adjacent frozen plan, B04 robustness, and B05 sensitivity. It regenerates B05 using the existing code (which regenerates B04 and reconciles B01–B03). Any mismatch fails before output creation. It never opens Spark or mutates Iceberg.

```bash
python benchmarks/experiments/b06_consolidate.py \
  --fixture artifacts/b01/a75a879c0a9a/b01-fixture.json \
  --baselines artifacts/b02/b02-baseline-plans.json \
  --comparison artifacts/b03/<run_id>/b03-comparison.json \
  --robustness artifacts/b04/b04-robustness.json \
  --sensitivity artifacts/b05/b05-sensitivity.json \
  --output-dir artifacts/b06
```

Replace `<run_id>` with the actual directory. Use a new output directory for each invocation; existing output is never overwritten. Partial output after a filesystem failure is not a passed run. Outputs: `b06-summary.json` (canonical evidence digests, physical summaries, drift, prediction, win/tie/loss counts), `benchmark-report.md`, `budget-sweep.csv` (all held-out policy evaluations), `prediction-probes.csv`, `physical-rewrites.csv`, and `budget-sensitivity.svg` (stable case). No additional dependencies. The canonical JSON digest is not a signature or independent proof of source authenticity. The evidence contains synthetic layouts and workloads; no fresh physical scan, independent replication, or cloud billing is performed. All eight sequential rewrites are measured once and counterfactual policies replay disjoint partition outcomes. Win/tie/loss counts include all settings, including zero/full budget, and are descriptive, not statistical confidence estimates. Do not claim superiority to density greedy or actual cloud savings. Retain source reports and original snapshot privately; review any exported evidence before publication.
