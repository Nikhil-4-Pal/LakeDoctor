"""EXP-007: offline planning and held-out replay; no cloud or Spark calls."""
import argparse
import hashlib
import json
import random
import sys
import uuid
from dataclasses import asdict
from datetime import datetime, timezone
from decimal import Decimal as D, ROUND_CEILING, ROUND_FLOOR
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'src'))
from lakedoctor.planner.budget import Candidate, Plan, exact, greedy, brute_force
from lakedoctor.economics.cost_model import Tariff, query_cost, maintenance_cost, storage_delta

MICRO=1_000_000
SCALE=1024
# Synthetic counts over 30 days; set independently of observed rewrite outcomes.
TRAIN={'uniform':{'narrow':120,'broad':10},'skewed':{'narrow':80,'broad':90},'bimodal':{'narrow':60,'broad':30}}
FUTURE={'stable':{'uniform':{'narrow':115,'broad':12},'skewed':{'narrow':75,'broad':95},'bimodal':{'narrow':65,'broad':30}},'drift':{'uniform':{'full_domain':150},'skewed':{'broad':120},'bimodal':{'narrow':180,'broad':60}}}


def micros(value, rounding):
    return int((value*MICRO).to_integral_value(rounding=rounding))


def make_candidates(forecasts, post, counts, costs, tariff, scale):
    result=[]
    for scope, entry in sorted(forecasts.items()):
        before=entry['predicted_candidate_bytes']['no_change']
        # Charge each whole query once. Each replay scope is an independent table.
        gross=sum((query_cost(before[p]*scale,0,tariff)-query_cost(post[scope][p]*scale,0,tariff))*n for p,n in counts[scope].items())
        result.append(Candidate(scope,'sort',costs[scope],micros(gross,ROUND_FLOOR)-costs[scope]))
    return result


def serialize(p):
    return {'selected':[asdict(c) for c in p.selected],'cost_micro_usd':p.cost,'net_micro_usd':p.net}


def feasible(p,budget):
    return p.cost<=budget and len({c.scope for c in p.selected})==len(p.selected)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--exp006',type=Path,required=True)
    parser.add_argument('--pre',type=Path,required=True)
    parser.add_argument('--tariffs',type=Path,default=ROOT/'configs/exp005_tariffs.json')
    parser.add_argument('--output-dir',type=Path,default=ROOT/'benchmarks/results')
    args=parser.parse_args()
    raw=args.pre.read_bytes(); frozen=json.loads(raw); digest=hashlib.sha256(raw).hexdigest()
    config=json.loads(args.tariffs.read_text()); t=Tariff(**config['tariff']); a=config['assumptions']
    forecasts=frozen['forecasts']
    if frozen['experiment_id']!='EXP-006' or set(forecasts)!=set(TRAIN): raise ValueError('Unexpected forecast artifact')
    maint=maintenance_cost(seconds=a['cloud_seconds'],dpus=a['cloud_dpus'],get_requests=a['maintenance_gets'],put_requests=a['maintenance_puts'],validation_usd=a['validation_usd'],other_usd=a['other_usd'],tariff=t)['total_usd']
    # Hold fixed planning costs in replay to isolate prediction/workload error.
    # Charge forecast sampling/analysis allowance to each sort action as a scenario assumption.
    costs={s:micros(maint+D('0.05')+storage_delta(old_bytes=f['before']['bytes']*SCALE,new_bytes=f['before']['bytes']*SCALE,horizon_days=a['horizon_days'],retention_days=a['retention_days'],tariff=t),ROUND_CEILING) for s,f in forecasts.items()}
    budget=1_250_000  # illustrative $1.25; at most two of the default scenario actions
    predicted={m:{s:f['predicted_candidate_bytes'][m] for s,f in forecasts.items()} for m in ('uniform','sample_quantile')}
    predicted['conservative_max']={s:{p:max(predicted['uniform'][s][p],predicted['sample_quantile'][s][p]) for p in frozen['predicates']} for s in forecasts}
    candidate_sets={m:make_candidates(forecasts,v,TRAIN,costs,t,SCALE) for m,v in predicted.items()}
    plans={'skip':Plan()}
    for m,cs in candidate_sets.items():
        plans[m+'_exact']=exact(cs,budget)
    plans['sample_quantile_greedy']=greedy(candidate_sets['sample_quantile'],budget)
    # Serialize before reading outcome data. This is offline replay, not a new live experiment.
    rid=uuid.uuid4().hex[:12]; args.output_dir.mkdir(parents=True,exist_ok=True)
    pre_path=args.output_dir/f'exp007-{rid}-plan.json'
    plan_artifact={'experiment_id':'EXP-007','source_prediction_sha256':digest,'budget_micro_usd':budget,'training_counts':TRAIN,'costs_micro_usd':costs,'plans':{m:serialize(p) for m,p in plans.items()},'candidates':{m:[asdict(c) for c in cs] for m,cs in candidate_sets.items()}}
    pre_path.write_text(json.dumps(plan_artifact,indent=2,sort_keys=True)+'\n')
    plan_digest=hashlib.sha256(pre_path.read_bytes()).hexdigest()
    evidence=json.loads(args.exp006.read_text())
    if not (evidence['experiment_id']=='EXP-006' and evidence['passed'] is True and evidence['run_id']==frozen['run_id'] and evidence['frozen_prediction_sha256']==digest and evidence['frozen_predictions']==frozen):
        raise ValueError('Source forecast/result mismatch')
    observed={s:v['observed_candidate_bytes'] for s,v in evidence['outcomes'].items()}
    replays={}
    for scenario,counts in FUTURE.items():
        cs=make_candidates(forecasts,observed,counts,costs,t,SCALE)
        values={(c.scope,c.action):c for c in cs}; oracle=brute_force(cs,budget)
        replay={}
        for m,p in plans.items():
            actual=Plan(tuple(values[(c.scope,c.action)] for c in p.selected))
            replay[m]={**serialize(actual),'predicted_net_micro_usd':p.net,'regret_micro_usd':oracle.net-actual.net}
        replay['hindsight_oracle']={**serialize(oracle),'regret_micro_usd':0}
        replays[scenario]={'future_counts':counts,'policies':replay}
    fixtures={
        'preselection_trap':(10,[Candidate('A','sort',10,11),Candidate('A','binpack',4,8),Candidate('B','binpack',6,10)]),
        'density_trap':(10,[Candidate('A','sort',6,12),Candidate('B','sort',5,9),Candidate('C','sort',5,9)]),
        'skip_unprofitable':(10,[Candidate('A','sort',1,-5),Candidate('B','binpack',2,0)]),
        'zero_budget':(0,[Candidate('A','sort',0,4),Candidate('A','binpack',0,3),Candidate('B','sort',1,9)]),
    }
    fixtures_report={}
    for name,(b,cs) in fixtures.items():
        ps={'preselect_greedy':greedy(cs,b,preselect=True),'greedy':greedy(cs,b),'exact':exact(cs,b),'reference':brute_force(cs,b)}
        fixtures_report[name]={'budget':b,'candidates':[asdict(c) for c in cs],'plans':{m:serialize(p) for m,p in ps.items()}}
    rng=random.Random(20261130); matches=0; greedy_losses=0; preselect_losses=0; all_feasible=True
    for _ in range(200):
        cs=[Candidate(str(g),str(i),rng.randrange(0,15),rng.randrange(-5,30)) for g in range(rng.randrange(1,7)) for i in range(rng.randrange(1,4))]
        b=rng.randrange(0,30); p,q=exact(cs,b),brute_force(cs,b); g=greedy(cs,b); h=greedy(cs,b,preselect=True)
        matches+=(p.net,p.cost)==(q.net,q.cost); greedy_losses+=g.net<p.net; preselect_losses+=h.net<p.net
        all_feasible &= all(feasible(x,b) for x in (p,q,g,h))
    f=fixtures_report
    checks={'source_artifact_verified':True,'frozen_plan_unchanged':hashlib.sha256(pre_path.read_bytes()).hexdigest()==plan_digest,'reference_matches_all_random':matches==200,'all_random_plans_feasible':all_feasible,'fixture_reference_matches':all((v['plans']['exact']['net_micro_usd'],v['plans']['exact']['cost_micro_usd'])==(v['plans']['reference']['net_micro_usd'],v['plans']['reference']['cost_micro_usd']) for v in f.values()),'preselection_trap_detected':f['preselection_trap']['plans']['exact']['net_micro_usd']==18 and f['preselection_trap']['plans']['preselect_greedy']['net_micro_usd']==10,'density_trap_detected':f['density_trap']['plans']['exact']['net_micro_usd']==18 and f['density_trap']['plans']['greedy']['net_micro_usd']==12,'skip_unprofitable':not f['skip_unprofitable']['plans']['exact']['selected'],'all_replay_plans_feasible':all(feasible(p,budget) for p in plans.values()) and all(v['cost_micro_usd']<=budget and v['regret_micro_usd']>=0 for r in replays.values() for v in r['policies'].values())}
    report={'experiment_id':'EXP-007','run_id':rid,'timestamp_utc':datetime.now(timezone.utc).isoformat(),'source_run_id':frozen['run_id'],'plan_sha256':plan_digest,'frozen_plan':plan_artifact,'config':config,'scale':SCALE,'analysis_allowance_usd':'0.05','fixtures':fixtures_report,'randomized':{'trials':200,'reference_matches':matches,'greedy_losses':greedy_losses,'preselect_greedy_losses':preselect_losses},'replays':replays,'checks':checks,'passed':all(checks.values()),'limitations':['Offline replay of EXP-006 candidate bytes, not physical scan or billed cloud bytes; future counts synthetic.','Actual replay costs held fixed to forecast scenario; no measured cloud spend; illustrative scale and tariffs.','Each replay scope is a separate table and only sort/skip is supported by measured evidence; competing binpack/sort benefits are synthetic fixtures only.','Conservative max of two predictions is not a calibrated upper bound. The $0.05 per selected action allowance is a hypothetical cost, not measured sampling expenditure; discovery costs of rejected candidates are omitted.','Integer micro-USD rounding: costs rounded up, gross savings rounded down. Exact optimality applies only to the supplied additive independent-scope model, not arbitrary overlapping queries or real cloud costs.']}
    out=args.output_dir/f'exp007-{rid}.json'; out.write_text(json.dumps(report,indent=2,sort_keys=True)+'\n')
    print(f'Exact/reference agreement: {matches}/200; greedy losses: {greedy_losses}; preselect losses: {preselect_losses}')
    for scenario,r in replays.items():
        print(scenario)
        for m,v in r['policies'].items(): print(f"  {m:25} net=${v['net_micro_usd']/MICRO:.4f} regret=${v['regret_micro_usd']/MICRO:.4f}")
    for k,v in checks.items(): print(f"[{'PASS' if v else 'FAIL'}] {k}")
    print('Results saved to:',out); print('Frozen plan saved to:',pre_path)
    if not report['passed']: raise SystemExit(1)
    print('EXP-007 PASSED')

if __name__=='__main__': main()
