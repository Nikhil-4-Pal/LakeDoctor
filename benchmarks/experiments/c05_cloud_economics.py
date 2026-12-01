"""Offline calibration of the C02–C04 evidence; never calls AWS or Spark."""
import argparse
from collections import Counter
from decimal import Decimal, localcontext, ROUND_CEILING
from fractions import Fraction
from pathlib import Path
import math
import c04_cloud_maintenance as m
import c03_athena_telemetry as c
from c03_athena_telemetry import require, write

D = Decimal
TIB = 2**40
GIB = 2**30
RATE = D('5')  # illustrative USD/TiB, not invoice or verified regional quote
STORAGE = D('0.025')  # illustrative USD/GiB-month


def validate(f,b,a):
    m.validate_baseline(f,b)
    r=a['rewrite']
    require(a.get('passed') is True and a['schema_version']==1 and a['kind']=='cloud_maintenance_comparison','C04 identity')
    require(r.get('passed') is True and r['schema_version']==1 and r['kind']=='cloud_native_sort','Rewrite identity')
    require(a['fixture_sha256']==r['fixture_sha256']==m.digest(f) and a['baseline_sha256']==r['baseline_sha256']==m.digest(b) and a['rewrite_sha256']==m.digest(r),'Evidence digest mismatch')
    require(r['before_snapshot']==f['snapshot_id'] and r['after_snapshot']!=r['before_snapshot'] and a['queries']==c.queries(r['after_snapshot']),'Snapshot binding')
    require(r['target']==m.DAY and r['control']==m.CONTROL and r['rows']==c.ROWS and r['missing_rows']==r['extra_rows']==0 and all(r[k] is True for k in ('control_unchanged','old_snapshot_retained','s3_objects_verified')),'Rewrite checks')
    require(type(r['rewrite_seconds']) in (int,float) and math.isfinite(r['rewrite_seconds']) and r['rewrite_seconds']>0,'Invalid duration')
    for stage in ('before','after'):
        fs=r[stage+'_layout']
        require(all(set(x)=={'day','size','records','lo','hi'} for x in fs),'Unexpected compact file fields')
        require(m.layout_summary([dict(x,path=str(i)) for i,x in enumerate(fs)])==r[stage],'Layout totals')
        require(m.candidate_bytes(fs)==r['candidate_'+stage],'Candidate mismatch')
    require(r['before']==f['partitions'],'Original layout differs from C02')
    ctrl=lambda fs:Counter((x['size'],x['records'],x['lo'],x['hi']) for x in fs if x['day']==m.CONTROL)
    require(ctrl(r['before_layout'])==ctrl(r['after_layout']),'Control compact layout changed')
    require(len(r['metrics'])==1,'Rewrite metrics count')
    met=r['metrics'][0]; old,new=r['before'][m.DAY],r['after'][m.DAY]
    require(met['rewritten_data_files_count']==old['files'] and met['added_data_files_count']==new['files'] and met['rewritten_bytes_count']==old['bytes'] and met['failed_data_files_count']==met['removed_delete_files_count']==0,'Rewrite metrics')
    require(m.validate_runs(a['runs'],b['expected'])==a['summary'],'Replay summary')
    require(not ({x['query_execution_id'] for x in b['runs']} & {x['query_execution_id'] for x in a['runs']}),'Reused execution ID')
    require(m.compare(b['summary'],a['summary'],r['candidate_before'],r['candidate_after'])==a['comparison'],'Comparison mismatch')
    for k in ('scan_bytes','modeled_billable_bytes'):
        require(sum(x[k] for x in a['runs'])==a['total_'+k],'Replay totals')
    return r


def usd(n):
    return D(n)*RATE/TIB


def retention_cost(old,new,horizon,retention):
    """Data objects only, relative to keeping the original active layout."""
    require(all(type(x) is int and x>=0 for x in (old,new,horizon,retention)),'Invalid storage inputs')
    overlap=min(horizon,retention)
    return D(new*overlap+(new-old)*(horizon-overlap))*STORAGE/(GIB*30)


def break_even(saving,fixed):
    """Number of complete workload cycles, at a fixed storage horizon."""
    if saving<=0: return None
    return max(0,int((fixed/saving).to_integral_value(rounding=ROUND_CEILING)))


def ratio_forecast(candidate_before,candidate_after,scan_before):
    require(candidate_before>0 and min(candidate_after,scan_before)>=0,'Invalid calibration input')
    return round(Fraction(candidate_after*scan_before,candidate_before))


def build(f,b,a):
    r=validate(f,b,a)
    with localcontext() as ctx:
        ctx.prec=40
        per={}
        for q,x in a['comparison'].items():
            cb,ca,sb,sa=(x[k] for k in ('candidate_before','candidate_after','scan_before','scan_after'))
            forecast=ratio_forecast(cb,ca,sb)
            per[q]=dict(candidate_before=cb,candidate_after=ca,scan_before=sb,scan_after=sa,baseline_scan_candidate_ratio=sb/cb,observed_after_scan_candidate_ratio=sa/ca,baseline_ratio_post_layout_forecast=forecast,raw_candidate_error_bytes=ca-sa,ratio_forecast_error_bytes=forecast-sa,modeled_billable_before=x['billable_before'],modeled_billable_after=x['billable_after'],gross_scan_savings_usd_3_runs=str(usd(x['billable_before']-x['billable_after'])))
        # Keep actual per-run billable rounding, not rounding aggregate or median bytes.
        delta={q:sum(x['modeled_billable_bytes'] for x in b['runs'] if x['query']==q)-sum(x['modeled_billable_bytes'] for x in a['runs'] if x['query']==q) for q in c.FILTERS}
        require(all(v%3==0 for v in delta.values()),'Expected identical scan repeats for this fixture')
        require(all(len({x['scan_bytes'] for x in report['runs'] if x['query']==q})==1 for report in (b,a) for q in c.FILTERS),'Nonconstant scans; fixed per-shape cycles unsupported')
        old,new=r['before'][m.DAY]['bytes'],r['after'][m.DAY]['bytes']
        mixes={'equal_five_queries':{q:1 for q in c.FILTERS},'selective_p1_only':{'narrow_p1':1},'full_only':{'full':1},'hot_selective':{'full':1,'narrow_p1':80,'narrow_p2':10,'global_point':10}}
        scenarios=[]
        for name,mix in mixes.items():
            saving=usd(sum(delta[q]//3*n for q,n in mix.items()))
            for days in (7,30):
                storage=retention_cost(old,new,30,days)
                for cost in map(D,('0.01','0.10','1.00')):
                    fixed=cost+storage; n=break_even(saving,fixed)
                    scenarios.append(dict(mix=name,queries_per_cycle=sum(mix.values()),counts=mix,horizon_days=30,assumed_retention_days=days,assumed_other_incremental_cost_usd=str(cost),modeled_incremental_data_storage_usd=str(storage),fixed_horizon_cost_usd=str(fixed),gross_scan_savings_per_cycle_usd=str(saving),break_even_cycles=n,break_even_queries=None if n is None else n*sum(mix.values()),net_usd_at_100_cycles=str(100*saving-fixed)))
        bs,ats=b['total_scan_bytes'],a['total_scan_bytes']; bb,ab=b['total_modeled_billable_bytes'],a['total_modeled_billable_bytes']
        return dict(schema_version=1,kind='cloud_economic_calibration',passed=True,execution_authorized=False,fixture_sha256=m.digest(f),baseline_sha256=m.digest(b),comparison_sha256=m.digest(a),region=c.REGION,tariff_assumptions=dict(scan_usd_per_tib=str(RATE),storage_usd_per_gib_month=str(STORAGE),rounding_bytes=c.MIB,minimum_bytes=10*c.MIB,month_days=30,source='https://aws.amazon.com/athena/pricing/',note='Illustrative rates and binary units; not a verified regional invoice tariff.'),per_query=per,calibration=dict(probes=len(per),raw_candidate_mae_bytes=sum(abs(v['raw_candidate_error_bytes']) for v in per.values())/len(per),baseline_ratio_mae_bytes=sum(abs(v['ratio_forecast_error_bytes']) for v in per.values())/len(per),interpretation='Retrospective transfer of baseline scan/candidate ratios onto observed post-sort layouts, not a prospective layout or scan forecast.'),totals=dict(scan_before=bs,scan_after=ats,scan_reduction_fraction=(bs-ats)/bs,billable_before=bb,billable_after=ab,billable_reduction_fraction=(bb-ab)/bb,modeled_query_cost_before_usd=str(usd(bb)),modeled_query_cost_after_usd=str(usd(ab)),modeled_gross_query_savings_usd=str(usd(bb-ab)),maintenance_cost_measured_usd=None,actual_net_benefit_usd=None,decision='abstain_unmeasured_incremental_cost'),scenarios=scenarios,limitations=['One synthetic fixture and five query shapes; ratio transfer is retrospective and unvalidated out of sample.','No actual invoice, request counts, egress, local compute cost, metadata or validation cost measurements; scenario other cost is an assumption covering all incremental non-data-storage costs, not a measured expense.','Data-only storage model assumes old files are removed after hypothetical retention; no deletion is authorized.','Fixed 30-day horizon and repeatable scan volumes assumed; no workload forecast.','C03/C04 billing proxy uses binary units; no verified invoice arithmetic.','Offline evidence checks cannot independently prove live AWS execution or original file identities.'])


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--fixture',type=Path,default=Path('artifacts/c02/c02-cloud-iceberg.json'))
    p.add_argument('--baseline',type=Path,default=Path('artifacts/c03/c03-athena-baseline.json'))
    p.add_argument('--comparison',type=Path,default=Path('artifacts/c04/c04-comparison.json'))
    p.add_argument('--output',type=Path,default=Path('artifacts/c05/c05-economics.json'))
    a=p.parse_args(); report=build(m.read(a.fixture),m.read(a.baseline),m.read(a.comparison)); a.output.parent.mkdir(parents=True,exist_ok=True); write(a.output,report)
    print('Gross modeled savings USD:',report['totals']['modeled_gross_query_savings_usd']); print('Decision:',report['totals']['decision']); print('C05 CLOUD ECONOMIC CALIBRATION PASSED')

if __name__=='__main__': main()
