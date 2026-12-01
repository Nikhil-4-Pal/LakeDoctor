"""Bounded Athena SQL baseline on the C02 snapshot. No Iceberg mutations."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import statistics
import subprocess
import tempfile
import time
import uuid

from c02_cloud_iceberg import validate_plan, validate_metadata, require

REGION = 'ap-southeast-2'
PROFILE = 'LakeDoctor'
DATABASE = 'lakedoctor_benchmark'
TABLE = 'c02_smoke_transactions'
WORKGROUP = 'lakedoctor-benchmark'
MIB = 2**20
CUTOFF = 1024*MIB
ROWS = 240_000
REPEATS = 3
MASK = 2**64-1
P1,P2,P3,P4,P5 = 11400714785074694791,14029467366897019727,1609587929392839161,9650029242287828579,2870177450012600261
# (date parity, inclusive key lower, upper); None means unrestricted.
FILTERS = {'full':(None,1,10000),'partition':(0,1,10000),
           'narrow_p1':(0,100,200),'narrow_p2':(1,100,200),'global_point':(None,100,100)}


def rot(x,n):
    return ((x<<n)|(x>>(64-n))) & MASK


def spark_long_hash(i):
    # Spark xxhash64 on one signed 64-bit integer, seed 42.
    h = (42+P5+8)&MASK
    k = (rot((i*P2)&MASK,31)*P1)&MASK
    h = (rot(h^k,27)*P1+P4)&MASK
    h ^= h>>33
    h = (h*P2)&MASK
    h ^= h>>29
    h = (h*P3)&MASK
    h ^= h>>32
    return h if h < 2**63 else h-2**64


def expected(rows=ROWS):
    totals = {q:[0,0,0,0] for q in FILTERS}
    for i in range(rows):
        k = spark_long_hash(i)%10000+1
        for q,(parity,lo,hi) in FILTERS.items():
            if (parity is None or i%2==parity) and lo<=k<=hi:
                v=totals[q]
                v[0]+=1; v[1]+=i; v[2]+=k; v[3]+=64
    return totals


def queries(snapshot):
    require(isinstance(snapshot,str) and re.fullmatch('[1-9][0-9]{0,18}',snapshot) and int(snapshot)<2**63,'Invalid snapshot')
    result={}
    for q,(parity,lo,hi) in FILTERS.items():
        conditions=[]
        if parity is not None:
            conditions.append(f"event_date = DATE '2026-01-0{parity+1}'")
        if lo==hi:
            conditions.append(f'customer_id = {lo}')
        elif (lo,hi)!=(1,10000):
            conditions.append(f'customer_id BETWEEN {lo} AND {hi}')
        result[q]=(f'SELECT count(*) AS n, coalesce(sum(transaction_id),0) AS id_sum, '
                   f'coalesce(sum(customer_id),0) AS key_sum, coalesce(sum(length(payload)),0) AS payload_len '
                   f'FROM "{DATABASE}"."{TABLE}" FOR VERSION AS OF {snapshot}' +
                   (' WHERE '+' AND '.join(conditions) if conditions else ''))
    return result


def validate_source(p):
    require(all(p.get(k)==v for k,v in {'schema_version':1,'kind':'cloud_iceberg_smoke','region':REGION,'database':DATABASE,'table':TABLE,'rows':ROWS,'format_version':2,'append_batches':4,'missing_rows':0,'extra_rows':0}.items()),'Unexpected C02 report')
    require(all(p.get(k) is True for k in ('passed','glue_metadata_pointer_verified','s3_active_objects_verified')),'C02 evidence failed')
    require(set(p['partitions'])=={'2026-01-01','2026-01-02'},'Unexpected partitions')
    require(all(v['records']==ROWS//2 and v['files']>0 and v['bytes']>0 for v in p['partitions'].values()),'Invalid partition evidence')
    for k,total in [('files','files'),('records','rows'),('bytes','active_data_bytes')]:
        require(sum(v[k] for v in p['partitions'].values())==p[total],'C02 totals mismatch')
    queries(p['snapshot_id'])


def billing_proxy(n):
    require(type(n) is int and n>=0,'Invalid scan bytes')
    # Conservative model, including a 10 MiB floor even for zero-byte scans.
    return max(10*MIB, ((n+MIB-1)//MIB)*MIB)


def result_values(response):
    require(not response.get('NextToken'),'Unexpected paginated aggregate')
    rows=response['ResultSet']['Rows']
    require(len(rows)==2,'Expected header and one aggregate row')
    require([x['VarCharValue'] for x in rows[0]['Data']]==['n','id_sum','key_sum','payload_len'],'Unexpected result columns')
    vals=[int(x['VarCharValue']) for x in rows[1]['Data']]
    require(len(vals)==4 and all(v>=0 for v in vals),'Invalid aggregate')
    return vals


def telemetry(execution, qid, sql, bucket):
    require(execution['QueryExecutionId']==qid and execution['Query']==sql and execution['WorkGroup']==WORKGROUP,'Execution identity mismatch')
    require(execution['Status']['State']=='SUCCEEDED','Query did not succeed')
    require(execution['EngineVersion']['EffectiveEngineVersion']=='Athena engine version 3','Unexpected engine')
    require(execution['ResultConfiguration']['OutputLocation'].startswith(f's3://{bucket}/athena-results/'),'Unexpected output location')
    s=execution['Statistics']
    require(s.get('ResultReuseInformation',{}).get('ReusedPreviousResult') is False,'Reuse status missing or result reused')
    keys={'DataScannedInBytes':'scan_bytes','EngineExecutionTimeInMillis':'engine_ms','TotalExecutionTimeInMillis':'total_ms'}
    r={v:s[k] for k,v in keys.items()}
    require(all(type(x) is int and x>=0 for x in r.values()) and r['scan_bytes']<=CUTOFF,'Invalid telemetry or scan cutoff exceeded')
    r['modeled_billable_bytes']=billing_proxy(r['scan_bytes'])
    return r


def aws(*args):
    cmd=['aws','--profile',PROFILE,'--region',REGION,'--output','json','--no-cli-pager','--cli-connect-timeout','10','--cli-read-timeout','30',*args]
    text=subprocess.check_output(cmd,text=True,timeout=75)
    return json.loads(text) if text.strip() else {}


def write(path,data):
    with path.open('x') as f:
        json.dump(data,f,indent=2); f.write('\n'); f.flush(); os.fsync(f.fileno())


def preflight(bucket,snapshot):
    require(re.fullmatch('lakedoctor-benchmark-[0-9a-f]{16}',bucket),'Unexpected bucket')
    require(os.environ.get('LD_DATABASE')==DATABASE and os.environ.get('LD_WORKGROUP')==WORKGROUP,'Unexpected resource inventory')
    require(not any(os.environ.get(k) for k in ('AWS_ACCESS_KEY_ID','AWS_SECRET_ACCESS_KEY','AWS_SESSION_TOKEN','AWS_WEB_IDENTITY_TOKEN_FILE')),'Credential environment override')
    credits=validate_plan(aws('freetier','get-account-plan-state'))
    owner=aws('sts','get-caller-identity')['Account']
    public=aws('s3api','get-public-access-block','--bucket',bucket,'--expected-bucket-owner',owner)['PublicAccessBlockConfiguration']
    require(all(public.get(k) is True for k in ('BlockPublicAcls','IgnorePublicAcls','BlockPublicPolicy','RestrictPublicBuckets')),'Public access guard failed')
    enc=aws('s3api','get-bucket-encryption','--bucket',bucket,'--expected-bucket-owner',owner)['ServerSideEncryptionConfiguration']['Rules']
    require(len(enc)==1 and enc[0]['ApplyServerSideEncryptionByDefault']['SSEAlgorithm']=='AES256','Encryption guard failed')
    wg=aws('athena','get-work-group','--work-group',WORKGROUP)['WorkGroup']; cfg=wg['Configuration']
    require(wg['State']=='ENABLED' and cfg['EngineVersion']['EffectiveEngineVersion']=='Athena engine version 3' and cfg['EnforceWorkGroupConfiguration'] is True and cfg['BytesScannedCutoffPerQuery']==CUTOFF and cfg['ResultConfiguration']['OutputLocation']==f's3://{bucket}/athena-results/' and cfg['ResultConfiguration']['EncryptionConfiguration']['EncryptionOption']=='SSE_S3','Workgroup guard failed')
    pointer=get_pointer(bucket)
    with tempfile.TemporaryDirectory() as tmp:
        p=Path(tmp)/'metadata.json'
        aws('s3api','get-object','--bucket',bucket,'--key',pointer.removeprefix(f's3://{bucket}/'),'--expected-bucket-owner',owner,str(p))
        validate_metadata(json.loads(p.read_text()),f's3://{bucket}/warehouse/{TABLE}',snapshot)
    return credits,pointer


def get_pointer(bucket):
    p=aws('glue','get-table','--database-name',DATABASE,'--name',TABLE)['Table']['Parameters']
    require(p['table_type'].upper()=='ICEBERG','Not Iceberg')
    pointer=p['metadata_location']
    require(pointer.startswith(f's3://{bucket}/warehouse/{TABLE}/metadata/'),'Unexpected metadata location')
    return pointer


def run_query(sql,token,bucket,out):
    qid=None
    try:
        qid=aws('athena','start-query-execution','--query-string',sql,'--client-request-token',token,'--query-execution-context',f'Database={DATABASE},Catalog=AwsDataCatalog','--work-group',WORKGROUP,'--result-reuse-configuration','ResultReuseByAgeConfiguration={Enabled=false}')['QueryExecutionId']
        write(out/'execution-id.json',{'query_execution_id':qid})
        deadline=time.monotonic()+180
        while True:
            ex=aws('athena','get-query-execution','--query-execution-id',qid)['QueryExecution']
            state=ex['Status']['State']
            if state in ('SUCCEEDED','FAILED','CANCELLED'):
                write(out/'execution.json',ex)
                require(state=='SUCCEEDED',f'Query {state}: {ex["Status"].get("StateChangeReason", "")}' )
                break
            require(time.monotonic()<deadline,'Query polling timeout')
            time.sleep(2)
        r=telemetry(ex,qid,sql,bucket)
        data=aws('athena','get-query-results','--query-execution-id',qid,'--max-results','10','--no-paginate')
        r['result']=result_values(data); r['query_execution_id']=qid
        return r
    except BaseException:
        if qid:
            try: aws('athena','stop-query-execution','--query-execution-id',qid)
            except Exception: print('Cancellation unconfirmed; inspect saved execution ID in Athena.',flush=True)
        else: print('Submission status unknown; inspect workgroup history and saved request token.',flush=True)
        raise


def summarize(records):
    return {q:{'runs':len(rs),'median_scan_bytes':statistics.median(x['scan_bytes'] for x in rs),
              'median_engine_ms':statistics.median(x['engine_ms'] for x in rs),
              'median_total_ms':statistics.median(x['total_ms'] for x in rs),
              'total_modeled_billable_bytes':sum(x['modeled_billable_bytes'] for x in rs)}
            for q in FILTERS if (rs:=[x for x in records if x['query']==q])}


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--fixture',type=Path,default=Path('artifacts/c02/c02-cloud-iceberg.json'))
    ap.add_argument('--execute-baseline',action='store_true',required=True)
    a=ap.parse_args()
    p=json.loads(a.fixture.read_text()); validate_source(p)
    snapshot=p['snapshot_id']; bucket=os.environ['LD_BUCKET']; q=queries(snapshot); exp=expected()
    out=Path('artifacts/c03'); require(not out.exists(),'Previous C03 attempt exists; do not rerun')
    credits,pointer=preflight(bucket,snapshot)
    out.mkdir(parents=True,exist_ok=False)
    run=uuid.uuid4().hex; order=list(q); schedule=[(r,k) for r in range(REPEATS) for k in order[r:]+order[:r]]
    write(out/'frozen-workload.json',{'snapshot_id':snapshot,'queries':q,'expected':exp,'schedule':schedule,'run_id':run})
    records=[]; ids=set()
    for i,(r,k) in enumerate(schedule):
        validate_plan(aws('freetier','get-account-plan-state'))
        require(get_pointer(bucket)==pointer,'Metadata changed; stop')
        d=out/f'{i+1:02d}-{k}'; d.mkdir()
        token=hashlib.sha256(f'{run}:{i}'.encode()).hexdigest()
        write(d/'intent.json',{'token':token,'sql':q[k],'snapshot_id':snapshot,'repeat':r+1})
        item=run_query(q[k],token,bucket,d)
        require(item['query_execution_id'] not in ids,'Duplicate execution ID'); ids.add(item['query_execution_id'])
        item.update(query=k,repeat=r+1,ordinal=i+1)
        write(d/'result.json',item)
        require(item['result']==exp[k],f'Aggregate mismatch for {k}')
        require(get_pointer(bucket)==pointer,'Metadata changed during query')
        records.append(item); print(f'{i+1}/{len(schedule)} {k}: {item["scan_bytes"]} bytes',flush=True)
    after,pointer_after=preflight(bucket,snapshot); require(pointer_after==pointer,'Final metadata changed')
    report={'schema_version':1,'kind':'cloud_athena_baseline','passed':True,'region':REGION,'database':DATABASE,'table':TABLE,'snapshot_id':snapshot,'fixture_sha256':hashlib.sha256(json.dumps(p,sort_keys=True,separators=(',',':')).encode()).hexdigest(),'queries':q,'expected':exp,'runs':records,'summary':summarize(records),'total_scan_bytes':sum(x['scan_bytes'] for x in records),'total_modeled_billable_bytes':sum(x['modeled_billable_bytes'] for x in records),'reported_credits_before_usd':credits,'reported_credits_after_usd':after,'limitations':['One synthetic fixture; aggregate checks are not full row equivalence.','Athena reported scan bytes are not S3 transfer metrics or invoice charges.','Billing proxy assumes 1 MiB rounding and 10 MiB minimum per query, not a verified bill; no price applied.','Credit reporting can lag; no hard aggregate spending cap.','Three sequential repeats; no cold-cache or independent physical replication claim.']}
    write(out/'c03-athena-baseline.json',report)
    print('C03 ATHENA BASELINE VALIDATION PASSED')

if __name__=='__main__': main()
