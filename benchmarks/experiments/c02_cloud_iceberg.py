"""Explicitly opted-in, bounded cloud integration smoke test; no Athena queries."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

REGION = 'ap-southeast-2'
PROFILE = 'LakeDoctorSpark'
DATABASE = 'lakedoctor_benchmark'
WORKGROUP = 'lakedoctor-benchmark'
NAME = 'c02_smoke_transactions'
ROWS = 240_000
BATCHES = 4
TABLE = f'cloud.{DATABASE}.{NAME}'
OUT = Path('artifacts/c02')


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def validate_plan(plan):
    require(plan.get('accountPlanType') == 'FREE' and plan.get('accountPlanStatus') == 'ACTIVE',
            'STOP: account is not on an active Free plan')
    credits = plan['accountPlanRemainingCredits']
    require(credits['unit'] == 'USD' and float(credits['amount']) > 90,
            'STOP: remaining reported credits must exceed USD 90')
    return float(credits['amount'])


def validate_metadata(metadata, location, snapshot):
    require(metadata['format-version'] == 2, 'Expected Iceberg v2')
    require(metadata['location'].rstrip('/') == location, 'Unexpected metadata table location')
    require(str(metadata['current-snapshot-id']) == snapshot, 'Glue metadata snapshot mismatch')


def validate_files(files, location):
    require(8 <= len(files) <= 64, 'Unexpected number of active files')
    scopes = {}
    paths = set()
    for f in files:
        require(f['content'] == 0 and f['file_format'].upper() == 'PARQUET', 'Unexpected file type')
        path = f['file_path']
        require(path.startswith(location + '/') and path not in paths, 'Unexpected or duplicate file path')
        paths.add(path)
        require(f['record_count'] > 0 and f['file_size_in_bytes'] > 0, 'Invalid file metrics')
        day = str(f['event_date'])
        s = scopes.setdefault(day, {'files': 0, 'records': 0, 'bytes': 0})
        s['files'] += 1
        s['records'] += f['record_count']
        s['bytes'] += f['file_size_in_bytes']
    require(set(scopes) == {'2026-01-01', '2026-01-02'}, 'Unexpected partition set')
    require(all(s['records'] == ROWS // 2 and s['files'] >= BATCHES for s in scopes.values()),
            'Partition metadata record or file counts failed')
    return scopes


def aws(*args):
    command = ['aws', '--profile', PROFILE, '--region', REGION, '--output', 'json', *args]
    return json.loads(subprocess.check_output(command, text=True))


def expected_sql(start, stop):
    return f'''SELECT id AS transaction_id,
        date_add(DATE '2026-01-01', CAST(pmod(id, 2) AS INT)) AS event_date,
        CAST(pmod(xxhash64(id), 10000) + 1 AS BIGINT) AS customer_id,
        sha2(CAST(id AS STRING), 256) AS payload
        FROM range({start}, {stop})'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--create-smoke', action='store_true', required=True)
    args = parser.parse_args()
    require(args.create_smoke, 'Explicit write opt-in required')
    require(os.environ.get('AWS_PROFILE') == PROFILE and os.environ.get('AWS_REGION') == REGION,
            'Use the documented Spark profile and region')
    require(os.environ.get('LD_DATABASE') == DATABASE and os.environ.get('LD_WORKGROUP') == WORKGROUP,
            'Unexpected database or workgroup')
    require(not any(os.environ.get(k) for k in ('AWS_ACCESS_KEY_ID','AWS_SECRET_ACCESS_KEY','AWS_SESSION_TOKEN','AWS_WEB_IDENTITY_TOKEN_FILE')),
            'Unexpected credential environment variables')
    bucket = os.environ['LD_BUCKET']
    require(re.fullmatch(r'lakedoctor-benchmark-[0-9a-f]{16}', bucket), 'Unexpected bucket name')
    prefix = f'warehouse/{NAME}/'
    location = f's3://{bucket}/{prefix.rstrip("/")}'
    warehouse = f's3://{bucket}/warehouse/'
    OUT.mkdir(parents=True, exist_ok=True)
    intent = OUT / 'c02-smoke-intent.json'
    report = OUT / 'c02-cloud-iceberg.json'
    require(not intent.exists() and not report.exists(), 'STOP: previous attempt recorded; do not rerun')
    credits_before = validate_plan(aws('freetier','get-account-plan-state'))
    owner = aws('sts','get-caller-identity')['Account']
    require(re.fullmatch(r'[0-9]{12}', owner), 'Invalid account identity')
    public = aws('s3api','get-public-access-block','--bucket',bucket,'--expected-bucket-owner',owner)['PublicAccessBlockConfiguration']
    require(all(public.get(k) is True for k in ('BlockPublicAcls','IgnorePublicAcls','BlockPublicPolicy','RestrictPublicBuckets')), 'S3 public access is not blocked')
    enc = aws('s3api','get-bucket-encryption','--bucket',bucket,'--expected-bucket-owner',owner)['ServerSideEncryptionConfiguration']['Rules']
    require(len(enc) == 1 and enc[0]['ApplyServerSideEncryptionByDefault']['SSEAlgorithm'] == 'AES256', 'Expected SSE-S3')
    db = aws('glue','get-database','--name',DATABASE)['Database']
    require(db['LocationUri'].rstrip('/') == warehouse.rstrip('/'), 'Glue database warehouse mismatch')
    wg = aws('athena','get-work-group','--work-group',WORKGROUP)['WorkGroup']
    cfg = wg['Configuration']
    require(wg['State'] == 'ENABLED' and cfg['EngineVersion']['EffectiveEngineVersion'] == 'Athena engine version 3'
            and cfg['EnforceWorkGroupConfiguration'] is True and cfg['BytesScannedCutoffPerQuery'] == 1073741824
            and cfg['ResultConfiguration']['OutputLocation'] == f's3://{bucket}/athena-results/'
            and cfg['ResultConfiguration']['EncryptionConfiguration']['EncryptionOption'] == 'SSE_S3', 'Athena safeguards mismatch')
    tables = aws('glue','get-tables','--database-name',DATABASE)['TableList']
    require(not any(t['Name'] == NAME for t in tables), 'STOP: smoke table already exists')
    objects = aws('s3api','list-objects-v2','--bucket',bucket,'--prefix',prefix,'--max-keys','1','--no-paginate','--expected-bucket-owner',owner)
    require(objects['KeyCount'] == 0, 'STOP: smoke warehouse prefix is not empty')
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName('LakeDoctor-C02-CloudIceberg')
        .config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
        .config('spark.sql.catalog.cloud','org.apache.iceberg.spark.SparkCatalog')
        .config('spark.sql.catalog.cloud.catalog-impl','org.apache.iceberg.aws.glue.GlueCatalog')
        .config('spark.sql.catalog.cloud.io-impl','org.apache.iceberg.aws.s3.S3FileIO')
        .config('spark.sql.catalog.cloud.warehouse',warehouse)
        .config('spark.sql.session.timeZone','UTC')
        .config('spark.sql.shuffle.partitions','4')
        .config('spark.sql.adaptive.enabled','false')
        .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    try:
        require(spark.version.startswith('4.1.'), 'Unexpected Spark version')
        with intent.open('x') as f:
            json.dump({'table': TABLE,'location': location,'rows': ROWS,'batches': BATCHES}, f, indent=2)
        spark.sql(f'''CREATE TABLE {TABLE} (
            transaction_id BIGINT, event_date DATE, customer_id BIGINT, payload STRING
        ) USING iceberg PARTITIONED BY (event_date) LOCATION '{location}'
        TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet',
            'write.parquet.compression-codec'='snappy', 'write.target-file-size-bytes'='1048576',
            'write.distribution-mode'='hash', 'write.metadata.metrics.column.customer_id'='full')''').collect()
        for i in range(BATCHES):
            validate_plan(aws('freetier','get-account-plan-state'))
            spark.sql(f'INSERT INTO {TABLE} ' + expected_sql(i*ROWS//BATCHES, (i+1)*ROWS//BATCHES)).collect()
            print(f'Append {i+1}/{BATCHES} committed', flush=True)
        spark.catalog.clearCache()
        spark.sql(f'REFRESH TABLE {TABLE}')
        actual = spark.table(TABLE)
        expected = spark.sql(expected_sql(0,ROWS))
        missing = expected.exceptAll(actual).count()
        extra = actual.exceptAll(expected).count()
        require(missing == 0 and extra == 0, 'Exact logical equivalence failed')
        refs = spark.sql(f"SELECT snapshot_id FROM {TABLE}.refs WHERE name = 'main'").collect()
        require(len(refs) == 1 and refs[0].snapshot_id > 0, 'No valid main snapshot')
        snapshot = str(refs[0].snapshot_id)
        files = [r.asDict() for r in spark.sql(f'''SELECT content, file_path, file_format,
            partition.event_date AS event_date, record_count, file_size_in_bytes FROM {TABLE}.files''').collect()]
        scopes = validate_files(files,location)
        glue = aws('glue','get-table','--database-name',DATABASE,'--name',NAME)['Table']
        params = glue['Parameters']
        require(params['table_type'].upper() == 'ICEBERG', 'Glue table not registered as Iceberg')
        metadata_path = params['metadata_location']
        require(metadata_path.startswith(location+'/metadata/'), 'Unexpected Glue metadata pointer')
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)/'metadata.json'
            aws('s3api','get-object','--bucket',bucket,'--key',metadata_path.removeprefix(f's3://{bucket}/'),'--expected-bucket-owner',owner,str(p))
            validate_metadata(json.loads(p.read_text()),location,snapshot)
        for f in files:
            head = aws('s3api','head-object','--bucket',bucket,'--key',f['file_path'].removeprefix(f's3://{bucket}/'),'--expected-bucket-owner',owner)
            require(head['ContentLength'] == f['file_size_in_bytes'] and head.get('ServerSideEncryption') == 'AES256', 'S3 file size/encryption mismatch')
        credits_after = validate_plan(aws('freetier','get-account-plan-state'))
        result = {'schema_version':1,'kind':'cloud_iceberg_smoke','passed':True,
            'region':REGION,'spark_version':spark.version,'iceberg_version':'1.12.0','format_version':2,
            'database':DATABASE,'table':NAME,'snapshot_id':snapshot,'rows':ROWS,'append_batches':BATCHES,
            'missing_rows':missing,'extra_rows':extra,'partitions':scopes,'files':len(files),
            'active_data_bytes':sum(f['file_size_in_bytes'] for f in files),
            'glue_metadata_pointer_verified':True,'s3_active_objects_verified':True,
            'reported_credits_before_usd':credits_before,'reported_credits_after_usd':credits_after,
            'limitations':['Credit reporting can lag; no measured cost claim.','Local compute; one synthetic fixture.','No Athena queries or maintenance performed.']}
        with report.open('x') as f:
            json.dump(result,f,indent=2)
            f.write('\n')
        print(json.dumps(result,indent=2))
        print('C02 CLOUD ICEBERG INTEGRATION PASSED')
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
