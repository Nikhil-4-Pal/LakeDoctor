"""Read-only retrospective drift stress test for the fixed B01/B03 catalog."""
from collections import Counter
from math import isfinite
from .fixture import TABLE, specification, workload, digest
from .baselines import build, select
from .comparison import DAYS, IDS, counts, candidates, choose, evaluate, oracle, predict
from lakedoctor.prediction.layout import FileRange, candidate_bytes
from lakedoctor.workload.profiling import profile, signature, utc

SCENARIOS = ('stable', 'abrupt_drift', 'observed_shift', 'settled_shift')


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def load_layout(raw):
    require(set(raw) == set(DAYS), 'layout scopes mismatch')
    out = {}
    for d in DAYS:
        require(isinstance(raw[d], list) and 0 < len(raw[d]) <= 10000, 'invalid layout length')
        out[d] = []
        for f in raw[d]:
            require(set(f) == {'size_bytes','lo','hi'} and all(type(v) is int for v in f.values()) and f['size_bytes'] > 0 and 1 <= f['lo'] <= f['hi'] <= 10000, 'invalid file range')
            out[d].append(FileRange(**f))
    return out


def verify_evidence(fixture, baselines, frozen, comparison, spec, schema, queries, training, heldout):
    """Reconcile recorded evidence, not attest to a fresh physical rewrite."""
    require(comparison.get('kind') == 'benchmark_comparison' and comparison.get('schema_version') == 1 and comparison.get('passed') is True, 'B03 not passed')
    require(frozen.get('kind') == 'benchmark_frozen_plan' and frozen.get('schema_version') == 1 and frozen.get('execution_authorized') is False, 'invalid frozen plan')
    budget = baselines['budget_input_bytes']; target = spec['target_file_bytes']
    require(baselines == build(fixture,spec,schema,queries,training,budget), 'baseline mismatch')
    require(heldout == workload(spec)[3] and digest(heldout) == fixture['heldout_sha256'] == comparison['heldout_sha256'], 'heldout mismatch')
    for r in (frozen, comparison):
        require(r['fixture_sha256'] == digest(fixture) and r['baseline_sha256'] == digest(baselines) and r['budget_input_bytes'] == budget, 'evidence binding mismatch')
    require(comparison['frozen_plan_sha256'] == digest(frozen) and frozen['training_sha256'] == digest(training), 'frozen digest mismatch')
    require(comparison['fixture_run_id'] == fixture['run_id'] and comparison['table'] == TABLE and comparison['target_file_bytes'] == target and comparison['initial_snapshot'] == fixture['snapshot_id'] == frozen['snapshot_id'], 'snapshot binding mismatch')
    orig, pred, meas = (load_layout(comparison[k]) for k in ('original_layout','predicted_layout','measured_layout'))
    require(pred == predict(orig,target), 'prediction reproduction mismatch')
    c = counts(training['scenarios']['training']['events'])
    require(c == frozen['training_counts'], 'training counts mismatch')
    policies = {p['policy']:[v['partition'] for v in p['selected']] for p in baselines['plans']}
    policies['lakedoctor_uniform'] = choose(orig,pred,c,budget)
    require(policies == frozen['policies'] and frozen['predicted_candidates'] == [vars(x) for x in candidates(orig,pred,c)], 'frozen policy mismatch')
    require(frozen['predicted_training'] == {k:evaluate(orig,pred,v,c,budget) for k,v in policies.items()}, 'training evaluation mismatch')
    logical = dict(schema_equal=True,before_count=fixture['total_rows'],after_count=fixture['total_rows'],removed_rows=0,added_rows=0)
    require(set(comparison['actions']) == set(DAYS), 'missing rewrite action')
    checks = {'outside_scope_unchanged','target_files_replaced','records_preserved','rewrite_metrics','new_snapshot','exact_equivalence','main_unchanged'}
    sid = comparison['initial_snapshot']; seen = {sid}
    for d in DAYS:
        a = comparison['actions'][d]
        require(set(a['checks']) == checks and all(v is True for v in a['checks'].values()) and a['logical'] == logical, 'rewrite checks failed')
        require(a['before_snapshot'] == sid and isinstance(a['after_snapshot'],str) and a['after_snapshot'].isdigit() and a['after_snapshot'] not in seen, 'snapshot chain mismatch')
        sid = a['after_snapshot']; seen.add(sid)
        require(a['before'] == fixture['physical'][d], 'original summary mismatch')
        for name,fs in [('before',orig[d]),('after',meas[d])]:
            s = a[name]
            require(s == dict(files=len(fs),bytes=sum(x.size_bytes for x in fs),records=fixture['physical'][d]['records'],small_files=sum(x.size_bytes<target for x in fs),candidate_bytes_100_200=candidate_bytes(fs,100,200)), 'file summary mismatch')
        m = a['metrics']
        require(bool(m) and all(x['failed_data_files_count']==0 and x.get('removed_delete_files_count',0)==0 for x in m) and sum(x['rewritten_data_files_count'] for x in m)==len(orig[d]) and sum(x['added_data_files_count'] for x in m)==len(meas[d]) and sum(x['rewritten_bytes_count'] for x in m)==a['before']['bytes'], 'rewrite metric mismatch')
        require(isfinite(a['rewrite_seconds']) and a['rewrite_seconds'] >= 0, 'invalid elapsed time')
    require(sid == comparison['final_snapshot'] and comparison['final_logical'] == logical and comparison['measurement_input_bytes'] == fixture['total_bytes'], 'final reconciliation mismatch')
    h = counts(heldout['scenarios']['stable']['events'])
    stable = {k:evaluate(orig,meas,v,h,budget) for k,v in policies.items()}
    stable['hindsight_oracle'] = oracle(orig,meas,h,budget)
    require(h == comparison['heldout_counts'] and stable == comparison['stable_results'], 'stable replay mismatch')
    return orig,pred,meas


def observation_report():
    # Validated fixed B01 query catalog only. Not an arbitrary SQL parser.
    obs = []
    for i,q in enumerate(IDS):
        c = {}
        if i < 8:
            c['event_date'] = dict(type='date',lower=DAYS[i],upper=DAYS[i])
            c['customer_id'] = dict(type='integer',lower=100,upper=200)
        elif i == 8:
            c['customer_id'] = dict(type='integer',lower=100,upper=100)
        obs.append(dict(query_id=q,table=TABLE,status='supported' if c else 'unfiltered',reason=None,constraints=c))
    return dict(schema_version=1,dialect='spark',observations=obs,status_counts=dict(Counter(o['status'] for o in obs)))


def histories(training, scenario):
    require(scenario in SCENARIOS, 'unknown scenario')
    events = training['scenarios']['training']['events']
    as_of = utc(training['as_of'])
    from datetime import timedelta
    split = as_of - timedelta(days=training['config']['window_days'])
    out = []
    for e in events:
        q = e['query_id']; i = IDS.index(q)
        shifted = scenario == 'settled_shift' or (scenario == 'observed_shift' and utc(e['observed_at']) >= split)
        if shifted and i<8:
            q = IDS[7-i]
        out.append(dict(e,query_id=q,event_id=f'{scenario}-{e["event_id"]}'))
    return out


def profile_history(training, events):
    report = observation_report()
    p = profile(report,events,table=TABLE,as_of=training['as_of'],evidence_kind='synthetic',**training['config'])
    lookup = {signature(o):o['query_id'] for o in report['observations']}
    def vector(window,field):
        values = {q:0 for q in IDS}
        for row in p[window]['signatures']:
            q=lookup[signature(row['signature'])]; v=row[field]
            values[q] = v if field=='count' else round(v*1000000)
        return values
    return p, vector('baseline','count'),vector('recent','count'),vector('recent','decayed_count')


def stress(fixture,baselines,frozen,comparison,spec,schema,queries,training,heldout):
    orig,pred,meas=verify_evidence(fixture,baselines,frozen,comparison,spec,schema,queries,training,heldout)
    budget=frozen['budget_input_bytes']; results={}
    # Freeze decisions using predictions and scenario histories only. The actual
    # measured layouts are passed solely to the evaluation loop below.
    decisions={}
    for scenario in SCENARIOS:
        events=histories(training,scenario)
        p,baseline,recent,weighted=profile_history(training,events)
        pooled={q:baseline[q]+recent[q] for q in IDS}
        scopes=[dict(s,touching_queries=recent[IDS[i]]+recent['q09']+recent['q10']) for i,s in enumerate(baselines['scopes'])]
        policies={k:list(v) for k,v in frozen['policies'].items()}
        policies['frequency_recent']=[v['partition'] for v in select('frequency_first',scopes,budget)['selected']]
        policies['lakedoctor_pooled']=choose(orig,pred,pooled,budget)
        policies['lakedoctor_recent']=choose(orig,pred,recent,budget)
        policies['lakedoctor_recency']=choose(orig,pred,weighted,budget)
        policies['lakedoctor_gated']=policies['lakedoctor_recency'] if p['profile_gate']=='eligible_for_review' else []
        decisions[scenario]=dict(history_sha256=digest(events),baseline_counts=baseline,recent_counts=recent,recency_micro_weights=weighted,profile_gate=p['profile_gate'],gate_reasons=p['gate_reasons'],js_divergence_bits=p['js_divergence_bits'],policies=policies)
    for scenario,d in decisions.items():
        h=counts(heldout['scenarios']['stable' if scenario=='stable' else 'drift']['events'])
        best=oracle(orig,meas,h,budget)
        outcomes={k:evaluate(orig,meas,v,h,budget) for k,v in d['policies'].items()}
        outcomes['hindsight_oracle']=best
        for k,v in outcomes.items():
            v['regret_candidate_bytes']=best['avoided_candidate_bytes']-v['avoided_candidate_bytes']
            v['oracle_fraction']=v['avoided_candidate_bytes']/best['avoided_candidate_bytes'] if best['avoided_candidate_bytes'] else None
            v['decision']='abstain' if k=='lakedoctor_gated' and d['profile_gate']=='abstain' else ('select' if v['selected'] else 'skip')
            require(v['regret_candidate_bytes']>=0,'oracle mismatch')
        results[scenario]=dict(**d,heldout_counts=h,outcomes=outcomes)
    return dict(schema_version=1,kind='benchmark_drift_robustness',fixture_sha256=digest(fixture),comparison_sha256=digest(comparison),frozen_plan_sha256=digest(frozen),training_sha256=digest(training),heldout_sha256=digest(heldout),decision_sha256=digest(decisions),budget_input_bytes=budget,execution_authorized=False,passed=True,scenarios=results,limitations=['Retrospective synthetic stress test of one observed B03 layout; not independent temporal or physical replications.','Observed and settled histories are constructed from reversed B01 training popularity, not future observations. Held-out drift uses the same reversed distribution by design.','Gate is the actual M04 profiler on fixed known query signatures; recency scores rounded to millionths of observation weight.','Each scenario restarts from the original layout and budget; no cumulative rewrites, adaptation costs, latency or monetary claims.','Report reconciliation is not a fresh scan of the retained Iceberg snapshots.'])
