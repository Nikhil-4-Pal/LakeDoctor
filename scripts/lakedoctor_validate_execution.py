"""Create and rewrite a new disposable local fixture only. No external table input."""
import argparse
import json
from pathlib import Path
import sys
import uuid
from time import perf_counter
from datetime import datetime, timezone

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
from lakedoctor.execution.sandbox import (TABLE,TARGET,File,State,Rejected,make_plan,authorize,rewrite_sql,validate_transition,write_new,digest)

ROWS=240000
BATCHES=6


def snapshot(spark):
    return str(spark.sql(f"SELECT snapshot_id FROM {TABLE}.refs WHERE name='main'").first()[0])


def observe(spark):
    spark.catalog.refreshTable(TABLE)
    sid=snapshot(spark)
    rows=spark.sql(f"""SELECT content, spec_id, partition.event_day AS day, file_path AS path,
       file_size_in_bytes AS size, record_count AS records,
       readable_metrics.customer_id.lower_bound AS lo, readable_metrics.customer_id.upper_bound AS hi,
       readable_metrics.customer_id.null_value_count AS nulls
       FROM {TABLE}.files VERSION AS OF {int(sid)}""").limit(10001).collect()
    if len(rows)>10000: raise Rejected('fixture file limit exceeded')
    if any(r.content!=0 or r.spec_id!=0 or r.nulls!=0 for r in rows): raise Rejected('unsupported file content, spec, or null count')
    state=State(sid,tuple(File(r.path,r.day,r.size,r.records,r.lo,r.hi) for r in rows))
    if snapshot(spark)!=sid: raise Rejected('snapshot changed during observation')
    return state


def equivalence(spark,before,after):
    left=spark.sql(f'SELECT * FROM {TABLE} VERSION AS OF {int(before)}')
    right=spark.sql(f'SELECT * FROM {TABLE} VERSION AS OF {int(after)}')
    return {'schema_equal':left.schema==right.schema,'before_count':left.count(),'after_count':right.count(),'removed_rows':left.exceptAll(right).count(),'added_rows':right.exceptAll(left).count()}


def execute(spark,plan,plan_hash,run_id,folder,label):
    before=observe(spark)
    authorize(plan,before,run_id,plan_hash,sandbox_opt_in=True)
    # Durable intent before mutation; a missing result means outcome needs inspection.
    write_new(folder/f'{label}-intent.json',{'plan':plan,'plan_sha256':plan_hash,'state':'intent_recorded'})
    authorize(plan,observe(spark),run_id,plan_hash,sandbox_opt_in=True)
    start=perf_counter()
    metrics=[r.asDict(recursive=True) for r in spark.sql(rewrite_sql(plan)).collect()]
    elapsed=perf_counter()-start
    after=observe(spark)
    logical=equivalence(spark,before.snapshot,after.snapshot)
    checks=validate_transition(before,after,plan,metrics,logical)
    checks['main_still_validated_snapshot']=snapshot(spark)==after.snapshot
    result={'plan_sha256':plan_hash,'before_snapshot':before.snapshot,'after_snapshot':after.snapshot,'before':before.summary(),'after':after.summary(),'rewrite_seconds':elapsed,'procedure_metrics':metrics,'logical_validation':logical,'checks':checks,'passed':all(checks.values())}
    write_new(folder/f'{label}-result.json',result)
    if not result['passed']: raise RuntimeError('rewrite validation failed; stop, retain fixture and audit artifacts')
    print(f'[PASS] {label}: {before.snapshot} -> {after.snapshot}')
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--execute-sandbox',action='store_true',help='explicitly allow writes to a fresh disposable local fixture')
    p.add_argument('--advisory-plan',type=Path,required=True,help='M06 plan used ONLY to test rejection')
    a=p.parse_args()
    if not a.execute_sandbox: p.error('explicit --execute-sandbox required')
    advisory=json.loads(a.advisory_plan.read_text())
    if advisory.get('kind')!='maintenance_plan' or advisory.get('execution_authorized') is not False or advisory.get('status')!='positive_scenario': p.error('expected a non-executable positive M06 plan')
    run_id=uuid.uuid4().hex[:12]
    # Fixed unique paths; do not accept user-supplied warehouse or table names.
    warehouse=ROOT/'warehouse'/'m07'/run_id
    folder=ROOT/'artifacts'/'m07'/run_id
    warehouse.mkdir(parents=True,exist_ok=False); folder.mkdir(parents=True,exist_ok=False)
    from pyspark.sql import SparkSession
    spark=(SparkSession.builder.appName('LakeDoctor-M07').master('local[4]').config('spark.sql.shuffle.partitions','8').config('spark.ui.enabled','false').config('spark.sql.session.timeZone','UTC').config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions').config('spark.sql.catalog.local','org.apache.iceberg.spark.SparkCatalog').config('spark.sql.catalog.local.type','hadoop').config('spark.sql.catalog.local.warehouse',str(warehouse)).getOrCreate())
    report={'schema_version':1,'kind':'sandbox_execution_validation','run_id':run_id,'timestamp_utc':datetime.now(timezone.utc).isoformat(),'warehouse':str(warehouse.relative_to(ROOT)),'table':TABLE,'rows':ROWS,'target_file_bytes':TARGET,'advisory_sha256':digest(advisory),'checks':{},'actions':{},'passed':False,'limitations':['Disposable single-writer local fixture; not M06 economic plan execution.','Preflight snapshot checks are not atomic compare-and-swap with native procedure commits.','Native rewrites commit before logical validation; failure stops subsequent actions, not automatic rollback.','Candidate full-file bytes are metadata proxies, not billed or physical I/O. No cloud validation.']}
    try:
        spark.sparkContext.setLogLevel('ERROR')
        # Refuse unexpected catalog configuration rather than touching another warehouse.
        if Path(spark.conf.get('spark.sql.catalog.local.warehouse')).resolve()!=warehouse.resolve() or spark.conf.get('spark.sql.catalog.local.type')!='hadoop': raise RuntimeError('unexpected catalog configuration')
        spark.sql('CREATE NAMESPACE local.lakedoctor')
        spark.sql(f"""CREATE TABLE {TABLE} (transaction_id BIGINT,event_day INT,customer_id BIGINT,payload STRING)
           USING iceberg PARTITIONED BY (event_day) TBLPROPERTIES ('format-version'='2','write.format.default'='parquet','write.target-file-size-bytes'='{TARGET}','write.metadata.metrics.column.customer_id'='full')""")
        for b in range(BATCHES):
            (spark.range(b*ROWS//BATCHES,(b+1)*ROWS//BATCHES).selectExpr('id AS transaction_id','CAST(pmod(id, 2)+1 AS INT) AS event_day','pmod(xxhash64(id),10000)+1 AS customer_id','sha2(CAST(id AS STRING),256) AS payload').writeTo(TABLE).append())
        initial=observe(spark)
        report['initial_snapshot']=initial.snapshot; report['initial']=initial.summary()
        report['checks']['fixture_rows']=spark.table(TABLE).count()==ROWS and all(x['records']==ROWS//2 and x['files']>1 for x in initial.summary().values())
        if not report['checks']['fixture_rows']: raise RuntimeError('invalid fixture')
        def reject(label,plan,hash_,state,opt_in=True):
            try: authorize(plan,state,run_id,hash_,sandbox_opt_in=opt_in)
            except Rejected as exc: report['checks'][label]=True; report.setdefault('rejections',{})[label]=str(exc)
            else: raise RuntimeError('expected rejection: '+label)
            if snapshot(spark)!=state.snapshot: raise RuntimeError('unexpected snapshot change')
        reject('m06_advisory_rejected',advisory,digest(advisory),initial)
        first=make_plan(initial,run_id,1,'binpack'); h=digest(first)
        write_new(folder/'binpack-plan.json',first)
        reject('missing_opt_in_rejected',first,h,initial,False)
        reject('tampered_plan_rejected',{**first,'day':2},h,initial)
        report['actions']['binpack']=execute(spark,first,h,run_id,folder,'binpack')
        current=observe(spark)
        reject('stale_plan_rejected',first,h,current)
        second=make_plan(current,run_id,2,'sort'); h2=digest(second)
        write_new(folder/'sort-plan.json',second)
        report['actions']['sort']=execute(spark,second,h2,run_id,folder,'sort')
        final=observe(spark); report['final_snapshot']=final.snapshot; report['final']=final.summary()
        logical=equivalence(spark,initial.snapshot,final.snapshot); report['final_validation']=logical
        report['checks']['end_to_end_equivalence']=logical['schema_equal'] and logical['before_count']==logical['after_count']==ROWS and logical['removed_rows']==logical['added_rows']==0
        report['checks']['main_still_final_snapshot']=snapshot(spark)==final.snapshot
        report['checks']['both_actions_validated']=all(v['passed'] for v in report['actions'].values()) and len(report['actions'])==2
        report['passed']=all(report['checks'].values())
        if not report['passed']: raise RuntimeError('final validation failed')
    except Exception as exc:
        report['error']=f'{type(exc).__name__}: {exc}'; report['passed']=False; raise
    finally:
        try:
            write_new(folder/'m07-execution.json',report)
            print('Report:',folder/'m07-execution.json')
        finally: spark.stop()
    print('M07 SANDBOX EXECUTION VALIDATION PASSED')

if __name__=='__main__': main()
