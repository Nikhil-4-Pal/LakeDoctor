"""Generate a fresh controlled Iceberg fixture and freeze synthetic workload schedules."""
import argparse
from functools import reduce
from pathlib import Path
import json
import sys
import uuid
from datetime import datetime, timezone

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'src'))
from lakedoctor.benchmarking.fixture import (TABLE, TARGET, specification, batch_ranges, key_sql, payload_sql, workload, digest)


def write_json(path, data):
    with path.open('x') as f:
        json.dump(data,f,indent=2,allow_nan=False); f.write('\n')


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--create-fixture',action='store_true',help='explicit permission to create a fresh local warehouse')
    a=p.parse_args()
    if not a.create_fixture: p.error('--create-fixture required')
    spec=specification(); schema,queries,schedule,heldout=workload(spec)
    run=uuid.uuid4().hex[:12]
    warehouse=ROOT/'warehouse'/'b01'/run; folder=ROOT/'artifacts'/'b01'/run
    warehouse.mkdir(parents=True,exist_ok=False); folder.mkdir(parents=True,exist_ok=False)
    write_json(folder/'specification.json',spec); write_json(folder/'schema.json',schema)
    write_json(folder/'training-schedule.json',schedule); write_json(folder/'heldout.json',heldout)
    with (folder/'queries.jsonl').open('x') as f:
        for q in queries: f.write(json.dumps(q)+'\n')
    report=dict(schema_version=1,kind='benchmark_fixture',run_id=run,created_at=datetime.now(timezone.utc).isoformat(),warehouse=str(warehouse.relative_to(ROOT)),table=TABLE,specification_sha256=digest(spec),schema_sha256=digest(schema),queries_sha256=digest(queries),training_sha256=digest(schedule),heldout_sha256=digest(heldout),passed=False,checks={},limitations=['Synthetic statements, not verified successful executions.','Append counts control fragmentation pressure, not exact file counts.','Logical fixture deterministic; file paths, snapshots, compressed sizes and timings may vary.','Local fixture only; no cloud cost or performance claims.'])
    spark=None
    try:
        from pyspark.sql import SparkSession, functions as F
        spark=(SparkSession.builder.appName('LakeDoctor-B01').master('local[4]')
               .config('spark.ui.enabled','false').config('spark.sql.shuffle.partitions','8')
               .config('spark.sql.session.timeZone','UTC').config('spark.sql.adaptive.enabled','false')
               .config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
               .config('spark.sql.catalog.local','org.apache.iceberg.spark.SparkCatalog')
               .config('spark.sql.catalog.local.type','hadoop').config('spark.sql.catalog.local.warehouse',str(warehouse)).getOrCreate())
        spark.sparkContext.setLogLevel('ERROR')
        if Path(spark.conf.get('spark.sql.catalog.local.warehouse')).resolve()!=warehouse.resolve() or spark.conf.get('spark.sql.catalog.local.type')!='hadoop':
            raise RuntimeError('unexpected catalog configuration')
        spark.sql('CREATE NAMESPACE local.lakedoctor')
        spark.sql(f"""CREATE TABLE {TABLE} (transaction_id BIGINT,event_date DATE,customer_id BIGINT,payload STRING)
            USING iceberg PARTITIONED BY (event_date) TBLPROPERTIES ('format-version'='2','write.format.default'='parquet',
            'write.target-file-size-bytes'='{TARGET}','write.metadata.metrics.column.customer_id'='full')""")
        for batch in range(max(s['batches'] for s in spec['scopes'])):
            frames=[]
            for scope,lo,hi in batch_ranges(spec,batch):
                frames.append(spark.range(lo,hi).selectExpr('id AS transaction_id',f"DATE '{scope['event_date']}' AS event_date",key_sql('id',scope['distribution'])+' AS customer_id',payload_sql('id')+' AS payload'))
            reduce(lambda l,r:l.unionByName(r),frames).repartition(8,'event_date').writeTo(TABLE).append()
            print(f'[PASS] append {batch+1}',flush=True)
        sid=str(spark.sql(f"SELECT snapshot_id FROM {TABLE}.refs WHERE name='main'").first()[0]); report['snapshot_id']=sid
        df=spark.sql(f'SELECT * FROM {TABLE} VERSION AS OF {int(sid)}')
        valid=F.lit(False)
        for s in spec['scopes']:
            valid=valid | ((F.col('event_date')==F.lit(s['event_date']).cast('date')) & (F.col('transaction_id')>=s['start_id']) & (F.col('transaction_id')<s['end_id']) & (F.col('customer_id')==F.expr(key_sql('transaction_id',s['distribution']))) & (F.col('payload')==F.expr(payload_sql('transaction_id'))))
        # Nulls cannot silently pass a validity predicate.
        logical=df.groupBy('event_date').agg(F.count('*').alias('rows'),F.countDistinct('transaction_id').alias('unique_ids'),F.min('transaction_id').alias('min_id'),F.max('transaction_id').alias('max_id'),F.sum(F.when(F.coalesce(valid,F.lit(False)),0).otherwise(1)).alias('invalid_rows'),F.sum(F.when(F.col('customer_id')<=1000,1).otherwise(0)).alias('low_keys'),F.sum(F.when(F.col('customer_id').between(100,200),1).otherwise(0)).alias('narrow_keys')).collect()
        logical={str(x.event_date):x.asDict() for x in logical}
        for v in logical.values(): v['event_date']=str(v['event_date'])
        files=spark.sql(f'''SELECT content,spec_id,partition.event_date AS event_date,file_size_in_bytes AS bytes,record_count AS records,readable_metrics.customer_id.lower_bound AS lo,readable_metrics.customer_id.upper_bound AS hi,readable_metrics.customer_id.null_value_count AS nulls FROM {TABLE}.files VERSION AS OF {int(sid)}''').limit(10001).collect()
        if len(files)>10000: raise RuntimeError('file metadata limit exceeded')
        physical={}
        for x in files:
            k=str(x.event_date); v=physical.setdefault(k,dict(files=0,bytes=0,records=0,small_files=0,candidate_bytes_100_200=0))
            v['files']+=1; v['bytes']+=x.bytes; v['records']+=x.records; v['small_files']+=int(x.bytes<TARGET)
            if x.lo is None or x.hi is None or x.lo<=200 and x.hi>=100: v['candidate_bytes_100_200']+=x.bytes
        expected={s['event_date']:s for s in spec['scopes']}; keys=set(expected)
        checks=report['checks']; checks['scope_coverage']=set(logical)==set(physical)==keys
        checks['exact_logical_fixture']=set(logical)==keys and all(v['rows']==v['unique_ids']==expected[k]['rows'] and v['min_id']==expected[k]['start_id'] and v['max_id']==expected[k]['end_id']-1 and v['invalid_rows']==0 for k,v in logical.items())
        checks['metadata_records_match']=set(physical)==keys and all(v['records']==expected[k]['rows'] and v['files']>=expected[k]['batches'] and v['bytes']>0 for k,v in physical.items())
        checks['complete_file_metrics']=bool(files) and all(x.content==0 and x.spec_id==0 and x.nulls==0 and x.lo is not None and x.hi is not None and 1<=x.lo<=x.hi<=10000 for x in files)
        checks['key_distribution']=set(logical)==keys and all((.08<=v['low_keys']/v['rows']<=.12 if expected[k]['distribution']=='uniform' else .89<=v['low_keys']/v['rows']<=.93) for k,v in logical.items())
        checks['snapshot_unchanged']=str(spark.sql(f"SELECT snapshot_id FROM {TABLE}.refs WHERE name='main'").first()[0])==sid
        report.update(logical=logical,physical=physical,total_rows=sum(v['rows'] for v in logical.values()),total_files=len(files),total_bytes=sum(x.bytes for x in files),passed=all(checks.values()))
        if not report['passed']: raise RuntimeError('fixture acceptance failed')
    except Exception as exc:
        report['error']=f'{type(exc).__name__}: {exc}'; report['passed']=False; raise
    finally:
        try:
            write_json(folder/'b01-fixture.json',report); print('Report:',folder/'b01-fixture.json')
        finally:
            if spark is not None: spark.stop()
    print('B01 BENCHMARK FIXTURE VALIDATION PASSED')

if __name__=='__main__': main()
