# LakeDoctor — Local comparative benchmark

## Scope and evidence

Fixture `a75a879c0a9a`; original snapshot `5151578196211302647`; final snapshot `5312422572354473221`.
All B01–B05 evidence was reconciled by regenerating B05 (which replays B04 and checks B01–B03). This is a read-only, offline audit.

## Physical rewrite validation

1,440,000 records; 8 native sorts; 0 removed and 0 added logical rows.
Files: 136 → 87 (36.03% reduction). Active compressed bytes: 56,008,580 → 54,995,182 (1.81% reduction).

| Partition | Files before | Files after | Narrow candidate-byte reduction |
|---|---:|---:|---:|
| 2026-01-01 | 12 | 5 | 79.93% |
| 2026-01-02 | 12 | 8 | 77.84% |
| 2026-01-03 | 12 | 5 | 81.34% |
| 2026-01-04 | 12 | 8 | 77.80% |
| 2026-01-05 | 20 | 17 | 89.48% |
| 2026-01-06 | 20 | 16 | 76.45% |
| 2026-01-07 | 24 | 15 | 89.63% |
| 2026-01-08 | 24 | 13 | 78.14% |

## Stable held-out policy comparison

Common budget: 15 MiB. Same sort-only action space.

| Policy | Selected partitions | Input bytes | Avoided candidate bytes | Reduction |
|---|---|---:|---:|---:|
| no_maintenance | None | 0 | 0 | 0.00% |
| threshold | 2026-01-08, 2026-01-01 | 13,944,358 | 440,110,784 | 26.68% |
| largest_first | 2026-01-07, 2026-01-01 | 14,250,042 | 448,212,526 | 27.18% |
| frequency_first | 2026-01-01, 2026-01-06 | 13,924,633 | 460,580,690 | 27.93% |
| lakedoctor_uniform | 2026-01-01, 2026-01-06 | 13,924,633 | 460,580,690 | 27.93% |
| hindsight_oracle | 2026-01-01, 2026-01-06 | 13,924,633 | 460,580,690 | 27.93% |

LakeDoctor ties frequency-first and the hindsight oracle at this budget; this is not a superiority claim.

## Drift robustness

| Scenario | JSD (bits) | Gate | Frozen LakeDoctor | Recency-weighted | Gated | Oracle |
|---|---:|---|---:|---:|---:|---:|
| stable | 0.0000 | eligible_for_review | 27.93% | 27.93% | 27.93% | 27.93% |
| abrupt_drift | 0.0000 | eligible_for_review | 7.56% | 7.56% | 7.56% | 36.05% |
| observed_shift | 0.5733 | abstain | 7.56% | 36.05% | 0.00% | 36.05% |
| settled_shift | 0.0000 | eligible_for_review | 7.56% | 36.05% | 36.05% | 36.05% |

## Prediction error

Normalized MAE = mean absolute error divided by each probe’s original partition bytes, averaged over probes.

| Distribution | Probes | No-change NMAE | Uniform predictor NMAE |
|---|---:|---:|---:|
| all | 64 | 48.12% | 9.01% |
| uniform | 32 | 53.24% | 2.87% |
| skewed | 32 | 43.01% | 15.16% |

## Budget sensitivity

45 settings; 315 policy evaluations on the same physical fixture.

| Comparator | LakeDoctor wins | Ties | Losses |
|---|---:|---:|---:|
| frequency_first | 20 | 24 | 1 |
| predicted_density_greedy | 5 | 33 | 7 |
| hindsight_oracle | 0 | 31 | 14 |

Exact optimization of predicted benefit does not guarantee observed optimality. See `budget-sweep.csv` for all settings and `budget-sensitivity.svg` for the stable case.

## Limitations and next steps

- One synthetic physical fixture; 45 settings are dependent retrospective replays, not 45 independent trials.
- Candidate full-file bytes are a pruning proxy, not measured I/O, latency, billed bytes or dollar savings.
- Sequential native sorts measured all partitions; per-policy results are additive counterfactual replays under a compressed input-byte budget.
- Uniform predictor is uncalibrated; exact predicted optimization can lose in observed outcomes. No prospective sample forecast on B03.
- Drift gating detects observed change, not future shifts; abstention sacrifices possible savings.
- Replay validates JSON evidence and algorithmic consistency, not independent live Spark execution or authenticity of source reports.
- No cloud validation or independent physical replications in B01–B06.

Next: independent physical replications with stronger fragmentation contrast, prospective sample-assisted forecasts, and bounded AWS scan/cost calibration.

## Canonical evidence digests

| Artifact | SHA-256 |
|---|---|
| fixture | `1a1a3f9953054fb7d4dacf2f5bc2c6cc8e1a404f110c620e0be4cc9254864dc3` |
| baselines | `5c0beb88e262ca8ca2555ab94865008e54b7d06825495359bf793d9d10b64177` |
| frozen_plan | `ad48ddf761d3762f0b7963a3d57d880f4a38243fe39d61c56d7693af3c9d8743` |
| comparison | `8bce26604463ddfdf3b35c04dcdc5e5a287055396a1499144358e5632d9d6404` |
| robustness | `dec789fce800b96b8df2b85589fa8532535b6ab5d7f234b63f02dd7e91b3f4ba` |
| sensitivity | `d5b7d0972423e4be987c1ae2583ff07ad206b8b9a4b9fa8ab57f5ba15aee06cf` |
| specification | `5466a1a15df1e20b56c4ad7605aadbc3dc66ef05710c1315d3ea57f79745c3c2` |
| schema | `6534fb2293fc87df3eb57ab2efd9276fdbc8e8130c5388d61c91f6dbe19e88b1` |
| queries | `f10d913a74cf6943a71c8a8a07d493548ae89c88102b9dd24ec2cb3ffb917a74` |
| training | `e09a1a598f7394af2ceab134648f1b7c696030ef4b414a5ff35084aa2584a866` |
| heldout | `621afa31d711cb943d931aca551a6b4d763b2e56411772428b4b7c56f1ce648f` |
