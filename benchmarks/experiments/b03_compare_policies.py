"""Measure disjoint sorts on the B01 local fixture, then replay frozen policies."""
import argparse,json,re,sys,uuid
from pathlib import Path
from time import perf_counter
ROOT=Path(__file__).resolve().parents[2]; sys.path.insert(0,str(ROOT/'src'))
from lakedoctor.benchmarking.fixture import TABLE,specification,digest,workload
from lakedoctor.benchmarking.baselines import build
from lakedoctor.benchmarking.comparison import File,DAYS,counts,group,ranges,predict,choose,evaluate,oracle,summarize,transition,candidates

def read(p): return json.loads(p.read_text())
def write(p,v):
    with p.open('x') as f: json.dump(v,f,indent=2,allow_nan=False); f.write('\n')
def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('--fixture',type=Path,required=True); p.add_argument('--baselines',type=Path,required=True); p.add_argument('--rewrite-benchmark',action='store_true'); a=p.parse_args()
    if not a.rewrite_benchmark: p.error('explicit --rewrite-benchmark required; advances B01 benchmark main')
    f=read(a.fixture); b=read(a.baselines); run=f['run_id']; folder=a.fixture.parent
    if not re.fullmatch(r'[0-9a-f]{12}',run) or folder.resolve()!=(ROOT/'artifacts'/'b01'/run).resolve(): raise ValueError('expected original local B01 report path')
    warehouse=ROOT/'warehouse'/'b01'/run
    if f['warehouse']!=str(warehouse.relative_to(ROOT)) or not warehouse.is_dir() or warehouse.resolve()!=warehouse.absolute(): raise ValueError('unexpected warehouse')
    spec=read(folder/'specification.json'); schema=read(folder/'schema.json'); qs=[json.loads(l) for l in (folder/'queries.jsonl').read_text().splitlines() if l.strip()]; training=read(folder/'training-schedule.json'); budget=b['budget_input_bytes']; target=spec['target_file_bytes']
    if b!=build(f,spec,schema,qs,training,budget): raise ValueError('baseline reproduction mismatch')
    c=counts(training['scenarios']['training']['events']); out=ROOT/'artifacts'/'b03'/uuid.uuid4().hex[:12]; out.mkdir(parents=True,exist_ok=False)
    from pyspark.sql import SparkSession
    spark=(SparkSession.builder.appName('LakeDoctor-B03').master('local[4]').config('spark.ui.enabled','false').config('spark.sql.shuffle.partitions','8').config('spark.sql.session.timeZone','UTC').config('spark.sql.ansi.doubleQuotedIdentifiers','false').config('spark.sql.adaptive.enabled','false').config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions').config('spark.sql.catalog.local','org.apache.iceberg.spark.SparkCatalog').config('spark.sql.catalog.local.type','hadoop').config('spark.sql.catalog.local.warehouse',str(warehouse)).getOrCreate())
    report=dict(schema_version=1,kind='benchmark_comparison',fixture_run_id=run,fixture_sha256=digest(f),baseline_sha256=digest(b),table=TABLE,initial_snapshot=f['snapshot_id'],budget_input_bytes=budget,target_file_bytes=target,actions={},passed=False,limitations=['Synthetic workload; candidate full-file bytes, not actual scans or billing.','All eight disjoint actions measured sequentially on one local table; policy outcomes replayed, not separately executed. Measurement total exceeds per-policy budget.','Byte-budget sort-only variant of LakeDoctor, not M06 dollar objective. Uniform predictions are not calibrated.','Single writer; checks not atomic with commits. Original snapshot retained; main advances; no automatic rollback or expiration.'])
    def sid():
        spark.catalog.refreshTable(TABLE)
        return str(spark.sql(f"SELECT snapshot_id FROM {TABLE}.refs WHERE name='main'").first()[0])
    def observe(s):
        rows=spark.sql(f'''SELECT content,spec_id,partition.event_date AS day,file_path AS path,file_size_in_bytes AS size,record_count AS records,readable_metrics.customer_id.lower_bound AS lo,readable_metrics.customer_id.upper_bound AS hi,readable_metrics.customer_id.null_value_count AS nulls FROM {TABLE}.files VERSION AS OF {int(s)}''').limit(10001).collect()
        if not rows or len(rows)>10000 or any(r.content!=0 or r.spec_id!=0 or r.nulls!=0 for r in rows): raise ValueError('unsupported metadata')
        return tuple(File(r.path,str(r.day),r.size,r.records,r.lo,r.hi) for r in rows)
    def logical(s,t):
        l=spark.sql(f'SELECT * FROM {TABLE} VERSION AS OF {int(s)}'); r=spark.sql(f'SELECT * FROM {TABLE} VERSION AS OF {int(t)}')
        return dict(schema_equal=l.schema==r.schema,before_count=l.count(),after_count=r.count(),removed_rows=l.exceptAll(r).count(),added_rows=r.exceptAll(l).count())
    def equivalent(v): return v==dict(schema_equal=True,before_count=f['total_rows'],after_count=f['total_rows'],removed_rows=0,added_rows=0)
    try:
        spark.sparkContext.setLogLevel('ERROR')
        if Path(spark.conf.get('spark.sql.catalog.local.warehouse')).resolve()!=warehouse.resolve() or spark.conf.get('spark.sql.catalog.local.type')!='hadoop': raise RuntimeError('catalog mismatch')
        current=sid()
        if current!=f['snapshot_id']: raise RuntimeError('stale B01 main; do not rerun on rewritten fixture')
        initial=observe(current)
        if summarize(initial,target)!=f['physical']: raise ValueError('B01 metadata mismatch')
        original={d:ranges(fs) for d,fs in group(initial).items()}; predicted=predict(original,target)
        if set(predicted)!=set(DAYS): raise ValueError('expected all eight fragmented scopes')
        policies={x['policy']:[v['partition'] for v in x['selected']] for x in b['plans']}; policies['lakedoctor_uniform']=choose(original,predicted,c,budget)
        frozen=dict(schema_version=1,kind='benchmark_frozen_plan',fixture_sha256=digest(f),baseline_sha256=digest(b),training_sha256=digest(training),snapshot_id=current,original_layout_sha256=digest([vars(x) for x in sorted(initial,key=lambda f:f.path)]),budget_input_bytes=budget,training_counts=c,policies=policies,predicted_candidates=[vars(x) for x in candidates(original,predicted,c)],predicted_training={k:evaluate(original,predicted,v,c,budget) for k,v in policies.items()},execution_authorized=False)
        write(out/'b03-frozen-plan.json',frozen); report['frozen_plan_sha256']=digest(frozen)
        print('Frozen plans:',policies,flush=True)
        before=initial; measured={}
        for d in DAYS:
            if sid()!=current or set(observe(current))!=set(before): raise RuntimeError('stale snapshot or layout')
            intent=dict(snapshot_id=current,partition=d,action='sort',frozen_plan_sha256=digest(frozen)); write(out/f'{d}-intent.json',intent)
            start=perf_counter(); metrics=[r.asDict(recursive=True) for r in spark.sql(f"""CALL local.system.rewrite_data_files(table => 'lakedoctor.benchmark_transactions',strategy => 'sort',sort_order => 'customer_id ASC NULLS FIRST',where => "event_date = DATE '{d}'",options => map('rewrite-all','true','target-file-size-bytes','{target}','partial-progress.enabled','false'))""").collect()]; elapsed=perf_counter()-start
            nxt=sid(); after=observe(nxt); lv=logical(current,nxt); checks=transition(before,after,d,metrics); checks.update(new_snapshot=nxt!=current,exact_equivalence=equivalent(lv),main_unchanged=sid()==nxt)
            action=dict(before_snapshot=current,after_snapshot=nxt,rewrite_seconds=elapsed,metrics=metrics,checks=checks,logical=lv,before=summarize(before,target)[d],after=summarize(after,target)[d]); report['actions'][d]=action; write(out/f'{d}-result.json',action)
            if not all(checks.values()): raise RuntimeError('validation failed; stop and preserve evidence')
            measured[d]=ranges(group(after)[d]); before=after; current=nxt; print('[PASS] sort',d,flush=True)
        report['measurement_input_bytes']=sum(x['before']['bytes'] for x in report['actions'].values()); report['final_snapshot']=current; report['final_logical']=logical(f['snapshot_id'],current)
        if not equivalent(report['final_logical']) or set(observe(f['snapshot_id']))!=set(initial) or sid()!=current or set(observe(current))!=set(before): raise RuntimeError('final snapshot check failed')
        # First access to held-out file, after decisions are frozen and native outcomes measured.
        held=read(folder/'heldout.json')
        if digest(held)!=f['heldout_sha256'] or held!=workload(spec)[3]: raise ValueError('held-out digest mismatch')
        h=counts(held['scenarios']['stable']['events']); report['heldout_sha256']=digest(held); report['heldout_counts']=h; report['stable_results']={k:evaluate(original,measured,v,h,budget) for k,v in policies.items()}; report['stable_results']['hindsight_oracle']=oracle(original,measured,h,budget)
        report['original_layout']={d:[vars(x) for x in fs] for d,fs in original.items()}; report['predicted_layout']={d:[vars(x) for x in fs] for d,fs in predicted.items()}; report['measured_layout']={d:[vars(x) for x in fs] for d,fs in measured.items()}; report['passed']=True
        for k,v in report['stable_results'].items(): print(k,v['selected'],v['avoided_candidate_bytes'])
    except Exception as exc:
        report['error']=f'{type(exc).__name__}: {exc}'; raise
    finally:
        try: write(out/'b03-comparison.json',report); print('Report:',out/'b03-comparison.json')
        finally: spark.stop()
    print('B03 COMPARATIVE BENCHMARK PASSED')
if __name__=='__main__': main()
