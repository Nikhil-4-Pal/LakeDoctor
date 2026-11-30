"""Deterministic B06 evidence reconciliation and reporting; no Spark or cloud writes."""
from collections import Counter
from csv import DictWriter
from html import escape
from io import StringIO
from .fixture import digest
from .sensitivity import build as replay_sensitivity

MODEL = 'lakedoctor_uniform'
COMPARATORS = ('frequency_first', 'predicted_density_greedy', 'hindsight_oracle')
MIB = 1024**2


def compare(rows, comparator):
    c = dict(wins=0, ties=0, losses=0)
    for row in rows:
        a, b = row['outcomes'][MODEL], row['outcomes'][comparator]
        delta = a['avoided_candidate_bytes'] - b['avoided_candidate_bytes']
        c['wins' if delta > 0 else 'losses' if delta < 0 else 'ties'] += 1
    return c


def sweep_rows(sensitivity):
    return [dict(scenario=name, budget_input_bytes=r['budget_input_bytes'], policy=p,
                 selected=';'.join(o['selected']), input_bytes=o['input_bytes'],
                 before_workload_bytes=o['before_workload_bytes'], after_workload_bytes=o['after_workload_bytes'],
                 avoided_candidate_bytes=o['avoided_candidate_bytes'], reduction_fraction=o['reduction_fraction'],
                 regret_candidate_bytes=o['regret_candidate_bytes'])
            for name, s in sensitivity['scenarios'].items() for r in s['budgets'] for p,o in r['outcomes'].items()]


def csv_text(rows):
    if not rows:
        raise ValueError('cannot export empty table')
    out = StringIO(newline=''); writer = DictWriter(out, fieldnames=list(rows[0]), lineterminator='\n')
    writer.writeheader(); writer.writerows(rows); return out.getvalue()


def build(fixture, baselines, frozen, comparison, robustness, sensitivity, spec, schema, queries, training, heldout):
    expected = replay_sensitivity(fixture, baselines, frozen, comparison, robustness, spec, schema, queries, training, heldout)
    if expected != sensitivity:
        raise ValueError('B05 evidence mismatch')
    rows = [r for s in sensitivity['scenarios'].values() for r in s['budgets']]
    physical = []
    for day, a in sorted(comparison['actions'].items()):
        physical.append(dict(partition=day, before_files=a['before']['files'], after_files=a['after']['files'],
            before_bytes=a['before']['bytes'], after_bytes=a['after']['bytes'], records=a['after']['records'],
            narrow_before_bytes=a['before']['candidate_bytes_100_200'], narrow_after_bytes=a['after']['candidate_bytes_100_200'],
            rewrite_seconds=a['rewrite_seconds']))
    totals = dict(rows=fixture['total_rows'], before_files=sum(x['before_files'] for x in physical),
        after_files=sum(x['after_files'] for x in physical), before_bytes=sum(x['before_bytes'] for x in physical),
        after_bytes=sum(x['after_bytes'] for x in physical), native_sorts=len(physical),
        added_rows=comparison['final_logical']['added_rows'], removed_rows=comparison['final_logical']['removed_rows'],
        procedure_seconds=sum(x['rewrite_seconds'] for x in physical))
    return dict(schema_version=1, kind='benchmark_consolidated_report', passed=True, execution_authorized=False,
        evidence_sha256={k:digest(v) for k,v in [('fixture',fixture),('baselines',baselines),('frozen_plan',frozen),('comparison',comparison),('robustness',robustness),('sensitivity',sensitivity),('specification',spec),('schema',schema),('queries',queries),('training',training),('heldout',heldout)]},
        fixture_run_id=fixture['run_id'], initial_snapshot=comparison['initial_snapshot'], final_snapshot=comparison['final_snapshot'],
        physical=physical, totals=totals, budget_input_bytes=comparison['budget_input_bytes'], stable=comparison['stable_results'],
        drift={k:dict(js_divergence_bits=v['js_divergence_bits'],gate=v['profile_gate'],outcomes=v['outcomes']) for k,v in robustness['scenarios'].items()},
        prediction=sensitivity['prediction']['summary'], file_counts=sensitivity['prediction']['file_counts'],
        sweep=dict(settings=len(rows), evaluations=sum(len(r['outcomes']) for r in rows), comparisons={p:compare(rows,p) for p in COMPARATORS}),
        limitations=['One synthetic physical fixture; 45 settings are dependent retrospective replays, not 45 independent trials.',
        'Candidate full-file bytes are a pruning proxy, not measured I/O, latency, billed bytes or dollar savings.',
        'Sequential native sorts measured all partitions; per-policy results are additive counterfactual replays under a compressed input-byte budget.',
        'Uniform predictor is uncalibrated; exact predicted optimization can lose in observed outcomes. No prospective sample forecast on B03.',
        'Drift gating detects observed change, not future shifts; abstention sacrifices possible savings.',
        'Replay validates JSON evidence and algorithmic consistency, not independent live Spark execution or authenticity of source reports.',
        'No cloud validation or independent physical replications in B01–B06.'])


def pct(x): return f'{100*x:.2f}%'


def markdown(r, sensitivity):
    t=r['totals']; lines=['# LakeDoctor — Local comparative benchmark', '',
      '## Scope and evidence', '', f"Fixture `{r['fixture_run_id']}`; original snapshot `{r['initial_snapshot']}`; final snapshot `{r['final_snapshot']}`.",
      'All B01–B05 evidence was reconciled by regenerating B05 (which replays B04 and checks B01–B03). This is a read-only, offline audit.', '',
      '## Physical rewrite validation','', f"{t['rows']:,} records; {t['native_sorts']} native sorts; {t['removed_rows']} removed and {t['added_rows']} added logical rows.",
      f"Files: {t['before_files']} → {t['after_files']} ({pct(1-t['after_files']/t['before_files'])} reduction). Active compressed bytes: {t['before_bytes']:,} → {t['after_bytes']:,} ({pct(1-t['after_bytes']/t['before_bytes'])} reduction).", '',
      '| Partition | Files before | Files after | Narrow candidate-byte reduction |','|---|---:|---:|---:|']
    for x in r['physical']:
        lines.append(f"| {x['partition']} | {x['before_files']} | {x['after_files']} | {pct(1-x['narrow_after_bytes']/x['narrow_before_bytes'])} |")
    lines += ['', '## Stable held-out policy comparison', '', f"Common budget: {r['budget_input_bytes']/MIB:g} MiB. Same sort-only action space.", '', '| Policy | Selected partitions | Input bytes | Avoided candidate bytes | Reduction |','|---|---|---:|---:|---:|']
    for p,o in r['stable'].items(): lines.append(f"| {p} | {', '.join(o['selected']) or 'None'} | {o['input_bytes']:,} | {o['avoided_candidate_bytes']:,} | {pct(o['reduction_fraction'])} |")
    lines += ['', 'LakeDoctor ties frequency-first and the hindsight oracle at this budget; this is not a superiority claim.', '', '## Drift robustness','', '| Scenario | JSD (bits) | Gate | Frozen LakeDoctor | Recency-weighted | Gated | Oracle |','|---|---:|---|---:|---:|---:|---:|']
    for s,v in r['drift'].items():
        o=v['outcomes']; lines.append(f"| {s} | {v['js_divergence_bits']:.4f} | {v['gate']} | "+' | '.join(pct(o[p]['reduction_fraction']) for p in (MODEL,'lakedoctor_recency','lakedoctor_gated','hindsight_oracle'))+' |')
    lines += ['', '## Prediction error', '', 'Normalized MAE = mean absolute error divided by each probe’s original partition bytes, averaged over probes.', '', '| Distribution | Probes | No-change NMAE | Uniform predictor NMAE |','|---|---:|---:|---:|']
    for s,v in r['prediction'].items(): lines.append(f"| {s} | {v['probes']} | {pct(v['no_change_normalized_mae'])} | {pct(v['uniform_normalized_mae'])} |")
    lines += ['', '## Budget sensitivity', '', f"{r['sweep']['settings']} settings; {r['sweep']['evaluations']} policy evaluations on the same physical fixture.", '', '| Comparator | LakeDoctor wins | Ties | Losses |','|---|---:|---:|---:|']
    for p,c in r['sweep']['comparisons'].items(): lines.append(f"| {p} | {c['wins']} | {c['ties']} | {c['losses']} |")
    lines += ['', 'Exact optimization of predicted benefit does not guarantee observed optimality. See `budget-sweep.csv` for all settings and `budget-sensitivity.svg` for the stable case.', '', '## Limitations and next steps', ''] + ['- '+x for x in r['limitations']]
    lines += ['', 'Next: independent physical replications with stronger fragmentation contrast, prospective sample-assisted forecasts, and bounded AWS scan/cost calibration.', '', '## Canonical evidence digests', '', '| Artifact | SHA-256 |','|---|---|']
    lines += [f'| {k} | `{v}` |' for k,v in r['evidence_sha256'].items()]
    return '\n'.join(lines)+'\n'


def budget_svg(sensitivity):
    """Standalone, accessible SVG of the stable sweep (all coordinates derived from evidence)."""
    rows=sensitivity['scenarios']['stable']['budgets']; xmax=max(r['budget_input_bytes']/MIB for r in rows)
    ymax=100; left, top, width, height=70, 70, 660, 300
    styles=[('frequency_first','Frequency-first','#64748b',''),('predicted_density_greedy','Density greedy','#2563eb','5 4'),('hindsight_oracle','Hindsight oracle','#b45309','8 5'),(MODEL,'LakeDoctor exact','#047857','')]
    def xy(r,p): return (left+width*r['budget_input_bytes']/MIB/xmax, top+height*(1-r['outcomes'][p]['reduction_fraction']*100/ymax))
    s=['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 800 475" role="img" aria-labelledby="title desc">','<title id="title">Stable workload budget sensitivity</title>','<desc id="desc">Candidate-byte reduction against rewrite-input budget. Overlapping lines indicate ties. Single physical fixture.</desc>','<rect width="800" height="475" fill="white"/>','<g font-family="Arial,sans-serif" fill="#172033">','<text x="40" y="30" font-size="22" font-weight="bold">Stable workload: budget sensitivity</text>','<text x="40" y="51" font-size="13">Candidate-byte reduction (%); offline replay, one fixture</text>']
    for v in range(0,101,20):
        y=top+height*(1-v/ymax); s += [f'<line x1="{left}" y1="{y}" x2="{left+width}" y2="{y}" stroke="#dbe2ea"/>',f'<text x="60" y="{y+4}" text-anchor="end" font-size="12">{v}%</text>']
    for r in rows:
        x,_=xy(r,MODEL); s.append(f'<text x="{x:.2f}" y="390" text-anchor="middle" font-size="12">{r["budget_input_bytes"]/MIB:g}</text>')
    for i,(p,label,color,dash) in enumerate(styles):
        points=' '.join(f'{x:.2f},{y:.2f}' for x,y in (xy(r,p) for r in rows)); s.append(f'<polyline points="{points}" fill="none" stroke="{color}" stroke-width="{3 if p==MODEL else 2}" stroke-dasharray="{dash}"/>'); x=40+190*i
        s += [f'<line x1="{x}" y1="445" x2="{x+24}" y2="445" stroke="{color}" stroke-width="3" stroke-dasharray="{dash}"/>',f'<text x="{x+29}" y="449" font-size="12">{escape(label)}</text>']
    s += ['<text x="400" y="415" text-anchor="middle" font-size="13">Rewrite-input budget (MiB)</text>','</g></svg>']; return '\n'.join(s)+'\n'
