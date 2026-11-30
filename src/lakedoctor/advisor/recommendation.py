"""Bounded exact planning with nonadditive whole-query scan billing."""
from dataclasses import dataclass
from decimal import Decimal as D, ROUND_CEILING, ROUND_FLOOR
from itertools import product
from math import prod
from lakedoctor.advisor.estimation import estimate, integer, layout_groups, candidate
from lakedoctor.prediction.layout import FileRange
from lakedoctor.persistence.metadata_store import digest, canonical
from lakedoctor.economics.cost_model import Tariff, billed_bytes, storage_delta
from lakedoctor.planner.budget import Candidate, exact

MICRO = D(1000000)

def micros(value, rounding):
    return int((D(value)*MICRO).to_integral_value(rounding=rounding))

@dataclass(frozen=True, order=True)
class Action:
    partition: str
    action: str
    cost: int
    deltas: tuple[int, ...]


def solve(base, counts, actions, tariff, budget, *, max_combinations=100000):
    """All deltas are signed candidate bytes, applied to disjoint scopes.
    Query request charges must be zero (enforced by integration adapter).
    No positive-marginal filtering: rounding can create joint profitability.
    """
    integer(budget); integer(max_combinations,1)
    actions=tuple(actions)
    if len(base)!=len(counts): raise ValueError('Query vector length mismatch')
    for x in (*base,*counts): integer(x)
    by_scope={}; seen=set()
    for a in actions:
        if not isinstance(a,Action) or not a.partition or not a.action or a.action=='skip': raise ValueError('Invalid action')
        integer(a.cost)
        key=(a.partition,a.action)
        if key in seen or len(a.deltas)!=len(base) or any(type(d) is not int for d in a.deltas): raise ValueError('Duplicate action or invalid delta')
        seen.add(key)
        if any(b+d<0 for b,d in zip(base,a.deltas)): raise ValueError('Negative individual candidate bytes')
        by_scope.setdefault(a.partition,[]).append(a)
    actions=tuple(sorted(actions))
    groups=[[None,*sorted(by_scope[k])] for k in sorted(by_scope)]
    combinations=prod(len(g) for g in groups)
    if combinations>max_combinations:
        return {'status':'abstain','reason':'combination_limit_exceeded','combinations':combinations,'selected':[],'optimality_proven':False}
    # Compute exact integer billed-byte differences before converting to USD.
    before_billed=[billed_bytes(b,tariff) for b in base]
    def evaluate(chosen):
        cost=sum(a.cost for a in chosen)
        after=[b+sum(a.deltas[i] for a in chosen) for i,b in enumerate(base)]
        if any(x<0 for x in after): raise ValueError('Overlapping/invalid scope deltas')
        billed=[billed_bytes(x,tariff) for x in after]
        delta=sum((b-c)*n for b,c,n in zip(before_billed,billed,counts))
        gross=micros(D(delta)*tariff.scan_usd_per_unit/tariff.scan_unit_bytes,ROUND_FLOOR)
        return {'selected':[{'partition':a.partition,'action':a.action,'cost_micro_usd':a.cost} for a in chosen], 'cost_micro_usd':cost,'gross_micro_usd':gross,'net_micro_usd':gross-cost,'after_candidate_bytes':after,'after_billed_proxy_bytes':billed}
    best=evaluate(()); best_key=(0,0,()); feasible=0
    for combo in product(*groups):
        chosen=tuple(a for a in combo if a is not None)
        if sum(a.cost for a in chosen)>budget: continue
        feasible+=1; p=evaluate(chosen)
        key=(-p['net_micro_usd'],p['cost_micro_usd'],tuple((a.partition,a.action) for a in chosen))
        if key<best_key: best,best_key=p,key
    lookup={(a.partition,a.action):a for a in actions}
    marginal=[Candidate(a.partition,a.action,a.cost,evaluate((a,))['net_micro_usd']) for a in actions]
    # Additive DP is comparison only; it must not authorize the final plan.
    try:
        additive=exact(marginal,budget)
        comparison=evaluate(tuple(lookup[(a.scope,a.action)] for a in additive.selected))
        comparison['sum_individual_net_micro_usd']=additive.net
    except RuntimeError:
        comparison={'status':'state_limit_exceeded'}
    return {'status':'positive_scenario' if best['selected'] else 'skip','reason':None if best['selected'] else 'no_positive_feasible_plan','optimality_proven':True,'combinations':combinations,'feasible_combinations':feasible,'before_candidate_bytes':list(base),'before_billed_proxy_bytes':before_billed,'additive_baseline':comparison,'individual_candidates':[dict(partition=a.scope,action=a.action,cost_micro_usd=a.cost,net_micro_usd=a.net) for a in marginal],**best}


def recommend(inspection,layout,profile,config,estimate_report,*,budget_micro_usd,byte_scale=1,query_multiplier=1,max_combinations=100000):
    integer(budget_micro_usd); integer(byte_scale,1); integer(query_multiplier,1); integer(max_combinations,1)
    # Recompute M05 rather than trusting editable marginal estimates or hashes alone.
    r=estimate(inspection,layout,profile,config,target_bytes=estimate_report['target_file_bytes'])
    if canonical(r)!=canonical(estimate_report): raise ValueError('Estimate does not reproduce from supplied inputs')
    assumptions=config['assumptions']; tariff=Tariff(**config['tariff'])
    if assumptions['query_gets_before'] or assumptions['query_gets_after']: raise ValueError('M06 requires zero query GET assumptions')
    report={'schema_version':1,'kind':'maintenance_plan','table':r['table'],'snapshot_id':r['snapshot_id'],'estimate_sha256':digest(r),'inspection_sha256':r['inspection_sha256'],'layout_sha256':r['layout_sha256'],'profile_sha256':r['profile_sha256'],'tariff_sha256':r['tariff_sha256'],'target_file_bytes':r['target_file_bytes'],'budget_micro_usd':budget_micro_usd,'byte_scale':byte_scale,'query_multiplier':query_multiplier,'max_combinations':max_combinations,'evidence_kind':'synthetic','execution_authorized':False,'profile_gate':r['profile_gate'],'gate_reasons':r['gate_reasons'],'limitations':['Whole-query candidate-byte proxy, not measured cloud billing.','Byte scaling multiplies candidate and retained storage bytes, not physical files; query multiplier scales projected counts.','Maintenance compute/request assumptions held fixed under scaling; not a production cost model.','Exact only over supplied disjoint candidate actions under the declared budget and scenario.','No query GET charges, no automatic execution; synthetic workload evidence.']}
    if r['status']=='abstain': return {**report,'status':'abstain','reason':'workload_gate','selected':[],'optimality_proven':False}
    groups=layout_groups(inspection,layout)
    original={k:[FileRange(f['size_bytes'],f['lo'],f['hi']) for f in fs] for k,fs in groups.items()}
    base=tuple(candidate(original,q['signature'])*byte_scale for q in r['queries'])
    counts=tuple(q['projected_queries']*query_multiplier for q in r['queries'])
    actions=[]
    for c in r['candidates']:
        part=c['partition']; virtual=[FileRange(**f) for f in c['virtual_layout']]
        new=dict(original,**{part:virtual})
        deltas=tuple(candidate(new,q['signature'])*byte_scale-b for q,b in zip(r['queries'],base))
        storage=storage_delta(old_bytes=sum(f.size_bytes for f in original[part])*byte_scale,new_bytes=sum(f.size_bytes for f in virtual)*byte_scale,horizon_days=r['horizon_days'],retention_days=assumptions['retention_days'],tariff=tariff)
        cost=micros(D(c['maintenance_usd'])+storage,ROUND_CEILING)
        actions.append(Action(part,c['action'],cost,deltas))
    return {**report,'queries':[dict(signature=q['signature'],projected_queries=n) for q,n in zip(r['queries'],counts)],**solve(base,counts,actions,tariff,budget_micro_usd,max_combinations=max_combinations)}
