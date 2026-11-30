"""EXP-004: Recover query frequencies and task metrics from real Spark events."""
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path
import random
from statistics import median
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
import uuid

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'src'))
from lakedoctor.workload.spark_events import collect_group_metrics, read_events

TABLE = 'local.lakedoctor.transactions'
RUN_ID = uuid.uuid4().hex[:12]
EXPECTED = {1: 2, 2: 4, 3: 8, 4: 16}


def run(event_dir, warehouse):
    spark = (SparkSession.builder.appName('LakeDoctor-EXP-004').master('local[4]')
             .config('spark.ui.enabled','false')
             .config('spark.sql.shuffle.partitions','8')
             .config('spark.eventLog.enabled','true')
             .config('spark.eventLog.dir',event_dir.as_uri())
             .config('spark.eventLog.compress','false')
             .config('spark.eventLog.rolling.enabled','false')
             .config('spark.speculation','false')
             .config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
             .config('spark.sql.catalog.local','org.apache.iceberg.spark.SparkCatalog')
             .config('spark.sql.catalog.local.type','hadoop')
             .config('spark.sql.catalog.local.warehouse',str(warehouse))
             .getOrCreate())
    sc = spark.sparkContext
    sc.setLogLevel('ERROR')
    records = {}
    try:
        spark.sql('CREATE NAMESPACE IF NOT EXISTS local.lakedoctor')
        spark.sql(f'''CREATE TABLE {TABLE} (id BIGINT, event_day INT, customer_id BIGINT,
            amount_cents BIGINT, payload STRING) USING iceberg PARTITIONED BY (event_day)
            TBLPROPERTIES ('format-version'='2')''')
        for batch in range(4):
            (spark.range(batch*50000,(batch+1)*50000).selectExpr(
                'id', 'CAST(pmod(id,4)+1 AS INT) AS event_day',
                'pmod(xxhash64(id),10000)+1 AS customer_id',
                'pmod(xxhash64(id,7),100000)+1 AS amount_cents',
                'sha2(CAST(id AS STRING),256) AS payload').writeTo(TABLE).append())
        assert spark.table(TABLE).count()==200000
        # Ground truth is the submitted schedule. Frequencies in the report are
        # recovered separately from successful jobs present in the event log.
        schedule=[day for day,count in EXPECTED.items() for _ in range(count)]+[None,None]
        random.Random(42).shuffle(schedule)
        for index, day in enumerate(schedule):
            group=f'exp004-{index:03d}'
            predicate='' if day is None else f'WHERE event_day = {day} AND customer_id BETWEEN 100 AND 200'
            sql=f'SELECT SUM(amount_cents) AS total, SUM(length(payload)) AS payload_chars FROM {TABLE} {predicate}'
            sc.setJobGroup(group, 'LakeDoctor controlled workload')
            try:
                start=perf_counter()
                rows=spark.sql(sql).collect()
                elapsed=(perf_counter()-start)*1000
                assert rows[0]['total'] is not None
                records[group]={'partition':day,'shape':'full_scan' if day is None else 'partition_and_customer_range',
                                'wall_ms':elapsed}
            finally:
                sc.clearJobGroup() if hasattr(sc,'clearJobGroup') else sc.setLocalProperty('spark.jobGroup.id',None)
        version=spark.version
    finally:
        spark.stop()
    return records,version


def main():
    # Raw event logs contain SQL/plans and local paths. Keep them temporary;
    # only the sanitized aggregate report is retained on success or failure.
    with TemporaryDirectory(prefix='lakedoctor-exp004-') as tmp:
        temp=Path(tmp)
        event_dir=temp/'events'; event_dir.mkdir()
        records,version=run(event_dir,temp/'warehouse')
        metrics,event_counts=collect_group_metrics(read_events(event_dir),records)
        observed=Counter()
        profiles=defaultdict(list)
        for group,record in records.items():
            m=metrics[group]
            label='unattributed_full_scan' if record['partition'] is None else str(record['partition'])
            if m['complete']:
                observed[label]+=1
            profiles[label].append({**record,**m})
        expected={str(k):v for k,v in EXPECTED.items()}
        expected['unattributed_full_scan']=2
        summaries={label:{'observed_query_count':observed[label],
                          'median_wall_ms':median(row['wall_ms'] for row in entries),
                          'task_count':sum(row['task_count'] for row in entries),
                          'spark_input_bytes':sum(row['input_bytes'] for row in entries),
                          'executor_run_ms':sum(row['executor_run_ms'] for row in entries)}
                   for label,entries in sorted(profiles.items())}
        checks={'application_end_present':event_counts.get('SparkListenerApplicationEnd',0)==1,
                'all_query_groups_observed':all(m['job_count']>0 for m in metrics.values()),
                'all_groups_complete':all(m['complete'] for m in metrics.values()),
                'query_counts_match_schedule':dict(observed)==expected,
                'some_task_input_metrics_available':any(m['input_metric_tasks']>0 for m in metrics.values()),
                'some_positive_input_bytes':any(m['input_bytes']>0 for m in metrics.values())}
        report={'experiment_id':'EXP-004','run_id':RUN_ID,'timestamp_utc':datetime.now(timezone.utc).isoformat(),
                'spark_version':version,'expected_query_counts':expected,'observed_query_counts':dict(observed),
                'partition_profiles':summaries,'queries':{k:{**records[k],**metrics[k]} for k in records},
                'event_counts':event_counts,'checks':checks,'passed':all(checks.values()),
                'limitations':['Job groups are assigned by this harness; partition attribution is supplied by its query manifest, not inferred from arbitrary SQL.',
                    'Input Metrics are Spark-reported task input counters, not Athena billing or exact S3 bytes.',
                    'Successful task totals exclude failed attempts and shared stages; not a full resource-billing ledger.',
                    'Full-table queries are counted separately; no partition attribution is assumed.',
                    'Controlled synthetic workload, uncompressed completed event logs only.']}
        out=ROOT/'benchmarks'/'results'/f'exp004-{RUN_ID}.json'
        out.parent.mkdir(parents=True,exist_ok=True)
        out.write_text(json.dumps(report,indent=2),encoding='utf-8')
        print('\nEXPERIMENT SUMMARY')
        for label,summary in summaries.items(): print(label,summary)
        for check,ok in checks.items(): print(f'[{"PASS" if ok else "FAIL"}] {check}')
        print(f'Results saved to: {out}')
        if not report['passed']: raise RuntimeError('EXP-004 acceptance checks failed')
        print('EXP-004 PASSED')


if __name__=='__main__': main()
