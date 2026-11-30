"""Retrospective prediction and budget sensitivity on the validated B03 layout."""
from .fixture import digest
from .comparison import DAYS, IDS, candidates, choose, evaluate, oracle
from .baselines import select
from .robustness import stress, load_layout, require
from lakedoctor.prediction.layout import candidate_bytes
from lakedoctor.planner.budget import greedy

MIB = 1024**2
BUDGETS = tuple(n*MIB for n in (0,5,10,15,20,25,30,40,54))
PROBES = ((100,100),(100,200),(1,1000),(5000,6000),(9200,9500),(1,8000),(1,10000),(10001,11000))


def prediction_errors(original, predicted, measured, spec):
    rows = []
    for s in spec['scopes']:
        d = s['event_date']; total = sum(f.size_bytes for f in original[d])
        for lo,hi in PROBES:
            actual = candidate_bytes(measured[d],lo,hi)
            before = candidate_bytes(original[d],lo,hi)
            estimate = candidate_bytes(predicted[d],lo,hi)
            rows.append(dict(partition=d,distribution=s['distribution'],lower=lo,upper=hi,original_bytes=before,predicted_bytes=estimate,observed_bytes=actual,original_partition_bytes=total,signed_error_bytes=estimate-actual))
    summary = {}
    for label in ('all','uniform','skewed'):
        r = [x for x in rows if label=='all' or x['distribution']==label]
        summary[label] = dict(probes=len(r),uniform_mae_bytes=sum(abs(x['signed_error_bytes']) for x in r)/len(r),no_change_mae_bytes=sum(abs(x['original_bytes']-x['observed_bytes']) for x in r)/len(r),uniform_normalized_mae=sum(abs(x['signed_error_bytes'])/x['original_partition_bytes'] for x in r)/len(r),no_change_normalized_mae=sum(abs(x['original_bytes']-x['observed_bytes'])/x['original_partition_bytes'] for x in r)/len(r),uniform_signed_bias_bytes=sum(x['signed_error_bytes'] for x in r)/len(r),underpredictions=sum(x['signed_error_bytes']<0 for x in r),overpredictions=sum(x['signed_error_bytes']>0 for x in r))
    return dict(probes=rows,summary=summary,file_counts=[dict(partition=d,predicted=len(predicted[d]),observed=len(measured[d])) for d in DAYS])


def validate_counts(c):
    require(set(c)==set(IDS) and all(type(n) is int and n>=0 for n in c.values()) and sum(c.values())>0,'invalid workload counts')


def sweep(original,predicted,measured,scopes,train,heldout,budgets=BUDGETS):
    validate_counts(train); validate_counts(heldout)
    require(bool(budgets) and all(type(b) is int and b>=0 for b in budgets) and list(budgets)==sorted(set(budgets)), 'invalid budget grid')
    require([s['partition'] for s in scopes]==list(DAYS), 'invalid scopes')
    ranked=[dict(s,touching_queries=train[q]+train['q09']+train['q10']) for q,s in zip(IDS[:8],scopes)]
    result=[]
    for budget in budgets:
        policies={p:[x['partition'] for x in select(p,ranked,budget)['selected']] for p in ('no_maintenance','threshold','largest_first','frequency_first')}
        policies['predicted_density_greedy']=[a.scope for a in greedy(candidates(original,predicted,train),budget).selected]
        policies['lakedoctor_uniform']=choose(original,predicted,train,budget)
        predicted_best=oracle(original,predicted,train,budget)
        planned={p:evaluate(original,predicted,s,train,budget) for p,s in policies.items()}
        require(planned['lakedoctor_uniform']['avoided_candidate_bytes']==predicted_best['avoided_candidate_bytes'],'exact solver mismatch')
        # Only after decisions are fixed, score with observed layout and evaluation counts.
        best=oracle(original,measured,heldout,budget)
        outcomes={p:evaluate(original,measured,s,heldout,budget) for p,s in policies.items()}
        outcomes['hindsight_oracle']=best
        for p,o in outcomes.items():
            o['regret_candidate_bytes']=best['avoided_candidate_bytes']-o['avoided_candidate_bytes']
            require(o['regret_candidate_bytes']>=0,'oracle regret negative')
        result.append(dict(budget_input_bytes=budget,policies=policies,predicted_training=planned,outcomes=outcomes))
    return result


def build(fixture,baselines,frozen,comparison,robustness,spec,schema,queries,training,heldout):
    # B04 stress() revalidates B01/B02/B03 and regenerates the entire B04 report.
    require(robustness==stress(fixture,baselines,frozen,comparison,spec,schema,queries,training,heldout),'B04 evidence mismatch')
    original,predicted,measured=(load_layout(comparison[k]) for k in ('original_layout','predicted_layout','measured_layout'))
    errors=prediction_errors(original,predicted,measured,spec)
    stable=robustness['scenarios']['stable']; drift=robustness['scenarios']['abrupt_drift']; settled=robustness['scenarios']['settled_shift']
    experiments={
        'stable':(frozen['training_counts'],stable['heldout_counts']),
        'abrupt_drift':(frozen['training_counts'],drift['heldout_counts']),
        'settled_shift':({q:2*settled['recent_counts'][q] for q in IDS},settled['heldout_counts']),
        'balanced':({q:24 for q in IDS},{q:12 for q in IDS}),
        'global_heavy':({q:10 if q in IDS[:8] else 80 for q in IDS},{q:5 if q in IDS[:8] else 40 for q in IDS}),
    }
    results={k:dict(training_counts=t,heldout_counts=h,budgets=sweep(original,predicted,measured,baselines['scopes'],t,h)) for k,(t,h) in experiments.items()}
    at15=next(x for x in results['stable']['budgets'] if x['budget_input_bytes']==baselines['budget_input_bytes'])
    for p in comparison['stable_results']:
        require({k:v for k,v in at15['outcomes'][p].items() if k!='regret_candidate_bytes'}==comparison['stable_results'][p], 'B03 anchor mismatch')
    return dict(schema_version=1,kind='benchmark_prediction_sensitivity',passed=True,execution_authorized=False,comparison_sha256=digest(comparison),robustness_sha256=digest(robustness),frozen_plan_sha256=digest(frozen),fixture_sha256=digest(fixture),prediction=errors,scenarios=results,limitations=['Retrospective exploratory probes and budget grid on one physical layout; no independent replications.','No-change is a forecast baseline, not a competing rewrite. Uniform estimates were frozen in B03; no sample-assisted forecast was frozen for this fixture.','Balanced and global-heavy workloads are synthetic sensitivity scenarios, selected after B03.','All policies use the same disjoint sort actions and byte budgets; no actual I/O, monetary savings or timing comparisons.','Exact solver optimizes predicted training benefit, not measured future benefit. Oracle uses measured outcomes and evaluation counts.'])
