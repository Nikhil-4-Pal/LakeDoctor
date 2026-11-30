"""EXP-005: offline sensitivity analysis, not an AWS billing benchmark."""
import argparse
import json
import sys
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'src'))
from lakedoctor.economics.cost_model import Tariff, billed_bytes, evaluate, maintenance_cost, storage_delta


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--exp003', type=Path, required=True)
    parser.add_argument('--tariffs', type=Path, default=ROOT / 'configs/exp005_tariffs.json')
    args = parser.parse_args()
    evidence = json.loads(args.exp003.read_text())
    config = json.loads(args.tariffs.read_text())
    if evidence.get('experiment_id') != 'EXP-003' or evidence.get('passed') is not True:
        raise ValueError('Requires a passing EXP-003 report')
    t = Tariff(**config['tariff'])
    a = config['assumptions']
    maint = maintenance_cost(seconds=a['cloud_seconds'], dpus=a['cloud_dpus'], get_requests=a['maintenance_gets'], put_requests=a['maintenance_puts'], validation_usd=a['validation_usd'], other_usd=a['other_usd'], tariff=t)
    results = []
    for scale in a['scales']:
        for frac in a['scan_proxy_fractions']:
            fraction = Decimal(frac)
            if not 0 < fraction <= 1 or not isinstance(scale,int) or scale < 1:
                raise ValueError('Invalid sensitivity scenario')
            for scenario, workload in evidence['evaluations'].items():
                for p, before in sorted(evidence['before'].items()):
                    after = evidence['after'][p]
                    # Independent one-partition candidate; no claim of actual scan bytes.
                    b = int(before['candidate_full_file_bytes'] * scale * fraction)
                    c = int(after['candidate_full_file_bytes'] * scale * fraction)
                    storage = storage_delta(old_bytes=before['bytes']*scale, new_bytes=after['bytes']*scale, horizon_days=a['horizon_days'], retention_days=a['retention_days'], tariff=t)
                    result = evaluate(before_scan_bytes=b, after_scan_bytes=c, before_gets=a['query_gets_before'], after_gets=a['query_gets_after'], queries=workload['query_counts'][p], maintenance_usd=maint['total_usd'], storage_delta_usd=storage, tariff=t)
                    results.append({'scale':scale,'scan_proxy_fraction':str(fraction),'scenario':scenario,'partition':p,'query_count':workload['query_counts'][p],'local_rewrite_seconds_observed':evidence['rewrites'][p]['seconds'],'rewrite_input_bytes_observed':evidence['rewrites'][p]['rewritten_bytes'],'scenario_before_scan_proxy_bytes':b,'scenario_after_scan_proxy_bytes':c,**result})
    small = [r for r in results if r['scale']==1]
    signed = evaluate(before_scan_bytes=20*t.rounding_bytes, after_scan_bytes=30*t.rounding_bytes, before_gets=0, after_gets=0, queries=5, maintenance_usd=0, storage_delta_usd=0, tariff=t)
    checks = {'all_cases_generated':len(results)==len(a['scales'])*len(a['scan_proxy_fractions'])*len(evidence['evaluations'])*len(evidence['before']), 'minimum_charge_per_query':billed_bytes(1,t)==max(t.minimum_bytes,t.rounding_bytes), 'signed_regression_preserved':signed['net_benefit_usd']<0, 'decision_matches_net':all((r['decision']=='positive_scenario')==(r['net_benefit_usd']>0) for r in results), 'source_rewrites_match':all(evidence['rewrites'][p]['rewritten_bytes']==v['bytes'] for p,v in evidence['before'].items())}
    # This is a factual outcome for the default tariff, not a required outcome under custom pricing.
    observations = {'all_local_scale_cases_have_zero_query_savings':bool(small) and all(r['signed_savings_per_query_usd']==0 for r in small)}
    rid=uuid.uuid4().hex[:12]
    report={'experiment_id':'EXP-005','run_id':rid,'timestamp_utc':datetime.now(timezone.utc).isoformat(),'source_run_id':evidence['run_id'],'config':config,'maintenance_scenario':maint,'cases':results,'observations':observations,'checks':checks,'passed':all(checks.values()),'limitations':['Candidate full-file bytes multiplied by a sensitivity factor are hypothetical query scan inputs, not measured Athena bytes.','Scale factors do not model real physical layouts or runtime scaling. Cloud runtime and DPU count are independent assumptions, not extrapolations from local Spark.','Query counts are synthetic held-out EXP-003 counts interpreted as counts over the assumed horizon, not real production forecasts.','Default request counts are zero placeholders; temporary storage, catalog, transfer and repeated maintenance are omitted unless explicitly accounted for in other_usd.','No AWS calls or actual cloud spending.']}
    out=ROOT/'benchmarks'/'results'/f'exp005-{rid}.json'
    out.parent.mkdir(parents=True,exist_ok=True)
    out.write_text(json.dumps(report,indent=2,default=str)+'\n')
    print('EXP-005: hypothetical economic sensitivity (USD)')
    print('Assumed maintenance total:',maint['total_usd'])
    for r in results:
        print(f"scale={r['scale']:4} fraction={r['scan_proxy_fraction']:>4} {r['scenario']:6} P{r['partition']} queries={r['query_count']:3} net={r['net_benefit_usd']:+.6f} {r['decision']}")
    for k,v in checks.items(): print(f"[{'PASS' if v else 'FAIL'}] {k}")
    print('Results saved to:',out)
    if not report['passed']: raise SystemExit(1)
    print('EXP-005 PASSED')

if __name__=='__main__': main()
