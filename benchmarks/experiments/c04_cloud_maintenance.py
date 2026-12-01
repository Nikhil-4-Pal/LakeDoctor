"""One scoped native sort, followed by bounded snapshot-pinned Athena replay."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import time
import uuid

import c02_cloud_iceberg as smoke
import c03_athena_telemetry as c
from c03_athena_telemetry import require, write

OUT = Path('artifacts/c04')
DAY = '2026-01-01'
CONTROL = '2026-01-02'
TABLE = smoke.TABLE
TARGET = 1048576


def digest(x):
    return hashlib.sha256(json.dumps(x, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def read(p):
    return json.loads(p.read_text())


def validate_runs(records, expected):
    order = list(c.FILTERS)
    schedule = [(r+1, k) for r in range(c.REPEATS) for k in order[r:]+order[:r]]
    require(len(records)==len(schedule), 'Unexpected execution count')
    ids=set()
    for i,(x,(r,k)) in enumerate(zip(records,schedule),1):
        require((x['ordinal'],x['repeat'],x['query'])==(i,r,k), 'Unexpected schedule')
        require(x['result']==expected[k], 'Incorrect aggregate')
        qid=x['query_execution_id']; require(str(uuid.UUID(qid))==qid and qid not in ids,'Invalid or duplicate query ID'); ids.add(qid)
        require(all(type(x[v]) is int and x[v]>=0 for v in ('scan_bytes','engine_ms','total_ms')), 'Invalid telemetry')
        require(x['scan_bytes']<=c.CUTOFF and x['engine_ms']<=x['total_ms'], 'Invalid scan or timing')
        require(x['modeled_billable_bytes']==c.billing_proxy(x['scan_bytes']), 'Billing proxy mismatch')
    return c.summarize(records)


def validate_baseline(f,b):
    c.validate_source(f)
    require(all(b.get(k)==v for k,v in dict(schema_version=1,kind='cloud_athena_baseline',region=c.REGION,database=c.DATABASE,table=c.TABLE,snapshot_id=f['snapshot_id'],fixture_sha256=digest(f)).items()) and b.get('passed') is True,'Baseline identity mismatch')
    require(b['queries']==c.queries(f['snapshot_id']) and b['expected']==c.expected(), 'Baseline workload mismatch')
    require(validate_runs(b['runs'],b['expected'])==b['summary'],'Baseline summary mismatch')
    for k in ('scan_bytes','modeled_billable_bytes'):
        require(sum(x[k] for x in b['runs'])==b['total_'+k], 'Baseline totals mismatch')


def layout_summary(files):
    require(0<len(files)<=128,'Invalid file count')
    paths=set(); scopes={}
    for f in files:
        require(f['day'] in (DAY,CONTROL) and f['path'] not in paths,'Invalid partition or duplicate file')
        paths.add(f['path'])
        require(all(type(f[k]) is int for k in ('size','records','lo','hi')) and f['size']>0 and f['records']>0 and 1<=f['lo']<=f['hi']<=10000,'Invalid file metrics')
        s=scopes.setdefault(f['day'],dict(files=0,records=0,bytes=0)); s['files']+=1; s['records']+=f['records']; s['bytes']+=f['size']
    require(set(scopes)=={DAY,CONTROL} and all(s['records']==120000 for s in scopes.values()),'Invalid partition totals')
    return scopes


def candidate_bytes(files):
    return {q:sum(f['size'] for f in files if (p is None or f['day']==(DAY if p==0 else CONTROL)) and f['lo']<=hi and f['hi']>=lo) for q,(p,lo,hi) in c.FILTERS.items()}


def transition(before,after,metrics):
    bs,ats=layout_summary(before),layout_summary(after)
    control=lambda fs: sorted((f for f in fs if f['day']==CONTROL),key=lambda f:f['path'])
    require(control(before)==control(after),'Untreated partition changed')
    require(not ({f['path'] for f in before if f['day']==DAY}&{f['path'] for f in after if f['day']==DAY}),'Target files not fully replaced')
    require(len(metrics)==1,'Unexpected procedure result'); m=metrics[0]
    require(m['rewritten_data_files_count']==bs[DAY]['files'] and m['added_data_files_count']==ats[DAY]['files'] and m['rewritten_bytes_count']==bs[DAY]['bytes'] and m['failed_data_files_count']==0,'Rewrite metrics mismatch')
    return bs,ats


def compare(before,after,old_candidates,new_candidates):
    result={}
    for k in c.FILTERS:
        x,y=before[k],after[k]; old=x['median_scan_bytes']; new=y['median_scan_bytes']
        result[k]=dict(candidate_before=old_candidates[k],candidate_after=new_candidates[k],scan_before=old,scan_after=new,scan_reduction_fraction=(old-new)/old if old else None,billable_before=x['total_modeled_billable_bytes'],billable_after=y['total_modeled_billable_bytes'],engine_ms_before=x['median_engine_ms'],engine_ms_after=y['median_engine_ms'],total_ms_before=x['median_total_ms'],total_ms_after=y['median_total_ms'])
    return result


def spark_rewrite(f,b,bucket):
    require(os.environ.get('AWS_PROFILE')==smoke.PROFILE,'Use LakeDoctorSpark for Spark')
    require(not OUT.exists(),'Previous C04 attempt exists; do not rerun')
    old=f['snapshot_id']; credits,pointer=c.preflight(bucket,old)
    owner=c.aws('sts','get-caller-identity')['Account']; require(smoke.aws('sts','get-caller-identity')['Account']==owner,'Spark CLI account mismatch')
    location=f's3://{bucket}/warehouse/{c.TABLE}'
    from pyspark.sql import SparkSession
    spark=(SparkSession.builder.appName('LakeDoctor-C04')
           .config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
           .config('spark.sql.catalog.cloud','org.apache.iceberg.spark.SparkCatalog')
           .config('spark.sql.catalog.cloud.catalog-impl','org.apache.iceberg.aws.glue.GlueCatalog')
           .config('spark.sql.catalog.cloud.io-impl','org.apache.iceberg.aws.s3.S3FileIO')
           .config('spark.sql.catalog.cloud.warehouse',f's3://{bucket}/warehouse/')
           .config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions','4')
           .config('spark.sql.adaptive.enabled','false').getOrCreate())
    def current():
        spark.catalog.refreshTable(TABLE)
        return str(spark.sql(f"SELECT snapshot_id FROM {TABLE}.refs WHERE name='main'").first()[0])
    def observe(s):
        rows=spark.sql(f'''SELECT content,spec_id,partition.event_date AS day,file_path AS path,file_size_in_bytes AS size,record_count AS records,readable_metrics.customer_id.lower_bound AS lo,readable_metrics.customer_id.upper_bound AS hi,readable_metrics.customer_id.null_value_count AS nulls FROM {TABLE}.files VERSION AS OF {int(s)}''').limit(129).collect()
        require(all(r.content==0 and r.spec_id==0 and r.nulls==0 and r.path.startswith(location+'/') for r in rows),'Unsupported metadata')
        fs=sorted([dict(day=str(r.day),path=r.path,size=r.size,records=r.records,lo=r.lo,hi=r.hi) for r in rows],key=lambda f:f['path']); layout_summary(fs); return fs
    def objects(fs):
        for x in fs:
            h=c.aws('s3api','head-object','--bucket',bucket,'--key',x['path'].removeprefix(f's3://{bucket}/'),'--expected-bucket-owner',owner)
            require(h['ContentLength']==x['size'] and h.get('ServerSideEncryption')=='AES256','S3 object validation failed')
    def table(s): return spark.sql(f'SELECT * FROM {TABLE} VERSION AS OF {int(s)}')
    try:
        spark.sparkContext.setLogLevel('WARN'); require(spark.version=='4.1.3','Unexpected Spark version')
        require(current()==old,'Stale main snapshot'); before=observe(old)
        require(layout_summary(before)==f['partitions'],'Live metadata differs from C02')
        objects(before)
        expected=spark.sql(smoke.expected_sql(0,c.ROWS)); original=table(old)
        require(expected.exceptAll(original).count()==0 and original.exceptAll(expected).count()==0,'Original data mismatch')
        OUT.mkdir(parents=True,exist_ok=False)
        sql=f'''CALL cloud.system.rewrite_data_files(table => '{c.DATABASE}.{c.TABLE}',strategy => 'sort',sort_order => 'customer_id ASC NULLS FIRST',where => "event_date = DATE '{DAY}'",options => map('rewrite-all','true','target-file-size-bytes','{TARGET}','partial-progress.enabled','false'))'''
        write(OUT/'rewrite-intent.json',dict(baseline_sha256=digest(b),fixture_sha256=digest(f),snapshot=old,metadata_pointer=pointer,sql=sql,original_layout=before,target=DAY))
        c.validate_plan(c.aws('freetier','get-account-plan-state'))
        require(current()==old and c.get_pointer(bucket)==pointer and observe(old)==before,'Stale plan')
        start=time.perf_counter(); metrics=[r.asDict(recursive=True) for r in spark.sql(sql).collect()]; elapsed=time.perf_counter()-start
        write(OUT/'procedure-result.json',dict(metrics=metrics,rewrite_seconds=elapsed))
        new=current(); c.queries(new); require(new!=old,'No new snapshot')
        parent=spark.sql(f'SELECT parent_id FROM {TABLE}.snapshots WHERE snapshot_id={int(new)}').first()
        require(parent is not None and str(parent[0])==old,'Unexpected snapshot parent')
        after=observe(new); bs,ats=transition(before,after,metrics)
        l,r=table(old),table(new); require(l.schema==r.schema,'Schema changed'); missing=l.exceptAll(r).count(); extra=r.exceptAll(l).count()
        require(missing==extra==0 and r.count()==c.ROWS,'Logical equivalence failed')
        require(observe(old)==before and current()==new,'Snapshot retention or main check failed')
        objects(before); objects(after)
        aftercredits,newpointer=c.preflight(bucket,new); require(newpointer!=pointer and current()==new,'Metadata pointer did not advance')
        # Publish only compact layouts; raw S3 paths remain in local intent.
        compact=lambda fs:[{k:v for k,v in x.items() if k!='path'} for x in fs]
        write(OUT/'c04-rewrite.json',dict(schema_version=1,kind='cloud_native_sort',passed=True,fixture_sha256=digest(f),baseline_sha256=digest(b),before_snapshot=old,after_snapshot=new,target=DAY,control=CONTROL,before=bs,after=ats,before_layout=compact(before),after_layout=compact(after),candidate_before=candidate_bytes(before),candidate_after=candidate_bytes(after),metrics=metrics,rewrite_seconds=elapsed,rows=c.ROWS,missing_rows=missing,extra_rows=extra,control_unchanged=True,old_snapshot_retained=True,s3_objects_verified=True,reported_credits_before_usd=credits,reported_credits_after_usd=aftercredits))
        # Bind second stage to exact metadata pointer without publishing its resource path.
        write(OUT/'post-rewrite-pointer.json',dict(pointer=newpointer))
    finally: spark.stop()
    print('C04 NATIVE CLOUD REWRITE VALIDATION PASSED')


def athena_replay(f,b,bucket):
    require(os.environ.get('AWS_PROFILE')==c.PROFILE,'Use LakeDoctor profile for Athena')
    m=read(OUT/'c04-rewrite.json'); require(m['passed'] is True and m['kind']=='cloud_native_sort' and m['fixture_sha256']==digest(f) and m['baseline_sha256']==digest(b) and m['before_snapshot']==f['snapshot_id'] and m['target']==DAY and m['control_unchanged'] is True and m['old_snapshot_retained'] is True and m['missing_rows']==m['extra_rows']==0,'Rewrite evidence mismatch')
    new=m['after_snapshot']; require(new!=f['snapshot_id'],'No new snapshot'); queries=c.queries(new)
    credits,pointer=c.preflight(bucket,new); require(pointer==read(OUT/'post-rewrite-pointer.json')['pointer'],'Metadata changed since rewrite')
    out=OUT/'athena'; require(not out.exists(),'Previous Athena replay exists; do not rerun'); out.mkdir()
    run=uuid.uuid4().hex; write(out/'frozen-workload.json',dict(snapshot_id=new,queries=queries,baseline_sha256=digest(b),rewrite_sha256=digest(m),run_id=run))
    records=[]; ids={x['query_execution_id'] for x in b['runs']}
    for i,x in enumerate(b['runs'],1):
        k=x['query']; c.validate_plan(c.aws('freetier','get-account-plan-state')); require(c.get_pointer(bucket)==pointer,'Metadata changed')
        d=out/f'{i:02d}-{k}'; d.mkdir(); token=hashlib.sha256(f'{run}:{i}'.encode()).hexdigest(); write(d/'intent.json',dict(token=token,sql=queries[k],snapshot_id=new,repeat=x['repeat']))
        item=c.run_query(queries[k],token,bucket,d); require(item['query_execution_id'] not in ids,'Duplicate execution ID'); ids.add(item['query_execution_id']); item.update(query=k,repeat=x['repeat'],ordinal=i); write(d/'result.json',item)
        require(item['result']==b['expected'][k] and c.get_pointer(bucket)==pointer,'Aggregate or snapshot changed'); records.append(item); print(f'{i}/15 {k}: {item["scan_bytes"]} bytes',flush=True)
    after,p=c.preflight(bucket,new); require(p==pointer,'Final metadata changed'); summary=validate_runs(records,b['expected'])
    result=dict(schema_version=1,kind='cloud_maintenance_comparison',passed=True,fixture_sha256=digest(f),baseline_sha256=digest(b),rewrite_sha256=digest(m),rewrite=m,queries=queries,runs=records,summary=summary,comparison=compare(b['summary'],summary,m['candidate_before'],m['candidate_after']),total_scan_bytes=sum(x['scan_bytes'] for x in records),total_modeled_billable_bytes=sum(x['modeled_billable_bytes'] for x in records),reported_credits_before_usd=credits,reported_credits_after_usd=after,limitations=['Single synthetic fixture; one scoped sort; sequential before/after without independent replication.','Candidate bytes are a metadata proxy; Athena scan bytes are not invoice or S3 transfer measurements.','Billing proxy is unchanged from C03, not verified charges.','Local Spark compute; no cloud compute pricing claim.','No atomic preflight-to-commit CAS; exclusive writer required; no automatic rollback or cleanup.'])
    write(OUT/'c04-comparison.json',result); print('C04 CLOUD MAINTENANCE COMPARISON PASSED')


def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('--fixture',type=Path,default=Path('artifacts/c02/c02-cloud-iceberg.json')); p.add_argument('--baseline',type=Path,default=Path('artifacts/c03/c03-athena-baseline.json')); g=p.add_mutually_exclusive_group(required=True); g.add_argument('--rewrite-p1',action='store_true'); g.add_argument('--execute-after',action='store_true'); a=p.parse_args(); f,b=read(a.fixture),read(a.baseline); validate_baseline(f,b); bucket=os.environ['LD_BUCKET']; (spark_rewrite if a.rewrite_p1 else athena_replay)(f,b,bucket)

if __name__=='__main__': main()
