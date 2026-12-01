"""Replay cloud evidence and inspect dedicated resources. Never deletes or submits queries."""
import argparse
import csv
import json
import os
import re
from pathlib import Path

import c03_athena_telemetry as c
import c04_cloud_maintenance as m
import c05_cloud_economics as e
from c03_athena_telemetry import require, write

SOURCES = ('c02/c02-cloud-iceberg.json','c03/c03-athena-baseline.json','c04/c04-comparison.json','c05/c05-economics.json')
OUT = Path('artifacts/c06')


def reduction(before, after):
    require(before > 0 and after >= 0, 'Invalid comparison')
    return (before-after)/before


def build(f,b,a,x):
    require(e.build(f,b,a)==x, 'C05 replay mismatch')
    r=a['rewrite']; totals=x['totals']; cal=x['calibration']
    per=[]
    for q,v in a['comparison'].items():
        per.append(dict(query=q, candidate_before=v['candidate_before'],candidate_after=v['candidate_after'],candidate_reduction_fraction=reduction(v['candidate_before'],v['candidate_after']),scan_before=v['scan_before'],scan_after=v['scan_after'],scan_reduction_fraction=reduction(v['scan_before'],v['scan_after']),modeled_billable_before=v['billable_before'],modeled_billable_after=v['billable_after'],modeled_billable_reduction_fraction=reduction(v['billable_before'],v['billable_after']),median_engine_ms_before=v['engine_ms_before'],median_engine_ms_after=v['engine_ms_after'],median_total_ms_before=v['total_ms_before'],median_total_ms_after=v['total_ms_after']))
    return dict(schema_version=1,kind='cloud_closeout_evidence',passed=True,execution_authorized=False,cleanup_verified=False,evidence_sha256={k:m.digest(v) for k,v in zip(('fixture','baseline','comparison','economics'),(f,b,a,x))},region=f['region'],spark_version=f['spark_version'],iceberg_version=f['iceberg_version'],format_version=f['format_version'],rows=f['rows'],missing_rows=r['missing_rows'],extra_rows=r['extra_rows'],native_sorts=1,rewrite_seconds=r['rewrite_seconds'],control_unchanged=r['control_unchanged'],historical_snapshot_retained_at_measurement=r['old_snapshot_retained'],before_files=sum(v['files'] for v in r['before'].values()),after_files=sum(v['files'] for v in r['after'].values()),before_active_bytes=sum(v['bytes'] for v in r['before'].values()),after_active_bytes=sum(v['bytes'] for v in r['after'].values()),query_executions_before=len(b['runs']),query_executions_after=len(a['runs']),per_query=per,economics=totals,tariff_assumptions=x['tariff_assumptions'],calibration=cal,relative_mae_reduction=1-cal['baseline_ratio_mae_bytes']/cal['raw_candidate_mae_bytes'],scenarios=x['scenarios'],reported_credits_at_measurement_usd=a['reported_credits_after_usd'],invoice_verified=False,limitations=list(dict.fromkeys(f['limitations']+b['limitations']+a['limitations']+x['limitations'])))


def markdown(s):
    pct=lambda n:f'{100*n:.2f}%'
    t=s['economics']; p=s['per_query'];
    lines=['# LakeDoctor — AWS cloud validation','', '## Scope','',f"Local Spark {s['spark_version']} and Iceberg {s['iceberg_version']} (format v{s['format_version']}) wrote a synthetic, two-partition table to S3 using Glue Catalog in `{s['region']}`. Athena engine 3 executed five query shapes three times per snapshot, with result reuse disabled during the original runs. A native sort rewrote only P1; P2 was retained as a comparison.",'','## Physical evidence','',f"- {s['rows']:,} records; {s['missing_rows']} missing and {s['extra_rows']} extra rows in bidirectional EXCEPT ALL.",f"- {s['before_files']} → {s['after_files']} active files; {s['before_active_bytes']:,} → {s['after_active_bytes']:,} active compressed bytes.",f"- Native sort procedure: {s['rewrite_seconds']:.2f} seconds (local compute, not cloud compute).",'- Original snapshot retained at measurement; P2 unchanged.','', '## Athena results','', '| Query | Candidate bytes before → after | Scan bytes before → after | Scan reduction | Modeled billable reduction | Median engine ms before → after |','|---|---:|---:|---:|---:|---:|']
    for q in p:
        lines.append(f"| {q['query']} | {q['candidate_before']:,} → {q['candidate_after']:,} | {q['scan_before']:,} → {q['scan_after']:,} | {pct(q['scan_reduction_fraction'])} | {pct(q['modeled_billable_reduction_fraction'])} | {q['median_engine_ms_before']} → {q['median_engine_ms_after']} |")
    lines += ['', f"Across 15 executions per snapshot, Athena-reported scan volume declined {pct(t['scan_reduction_fraction'])}; modeled billable volume declined {pct(t['billable_reduction_fraction'])}. All query aggregates matched. Selective P1 had lower scan volume but did not improve median engine time; the untreated P2 scan volume was unchanged.",'','## Economics','',f"At the illustrative $5/TiB tariff and binary 10 MiB minimum / 1 MiB rounding, gross modeled query savings were ${t['modeled_gross_query_savings_usd']}. Actual incremental maintenance cost and net benefit were not measured. Decision: `{t['decision']}`.",f"Retrospective baseline-ratio transfer onto observed post-sort layouts reduced mean absolute error by {pct(s['relative_mae_reduction'])} over five query shapes. This is not prospective validation.",'','Break-even examples (30 days, seven-day old-file retention, $0.01 assumed other incremental cost):','', '| Mix | Queries to break even |','|---|---:|']
    for v in s['scenarios']:
        if v['assumed_retention_days']==7 and v['assumed_other_incremental_cost_usd']=='0.01':
            n=v['break_even_queries']; lines.append(f"| {v['mix']} | {n:,} |" if n is not None else f"| {v['mix']} | No finite break-even |")
    lines += ['', '## Limits and reproducibility','', *('- '+v for v in s['limitations']), '', '- This report is a deterministic offline replay of C02–C05 summaries, not a fresh AWS execution. Original execution IDs, account IDs, bucket names and raw responses are excluded from this report. Keep original evidence privately.', '- Cleanup and invoice reconciliation are separate acceptance gates; neither is established by this report.', '', 'Replay: `python benchmarks/experiments/c06_cloud_closeout.py --report` (requires original C02–C05 reports in `artifacts/`).', '', 'Evidence digests (canonical JSON SHA-256):', '', *('- '+k+': `'+v+'`' for k,v in s['evidence_sha256'].items()), '']
    return '\n'.join(lines)


def resource_env():
    require(os.environ.get('LD_DATABASE')==c.DATABASE and os.environ.get('LD_WORKGROUP')==c.WORKGROUP,'Unexpected resource names')
    bucket=os.environ.get('LD_BUCKET',''); require(re.fullmatch(r'lakedoctor-benchmark-[0-9a-f]{16}',bucket),'Unexpected bucket name')
    require(not any(os.environ.get(k) for k in ('AWS_ACCESS_KEY_ID','AWS_SECRET_ACCESS_KEY','AWS_SESSION_TOKEN','AWS_WEB_IDENTITY_TOKEN_FILE')),'Credential override')
    return bucket


def validate_inventory(tables, keys, uploads, versioning, versions, query_ids, expected_ids):
    require(tables==[c.TABLE],'Unexpected Glue tables; do not clean up')
    require(bool(keys) and len(keys)==len(set(keys)) and all(k.startswith(f'warehouse/{c.TABLE}/') or k.startswith('athena-results/') for k in keys),'Unexpected or duplicate S3 keys')
    require(not uploads,'Multipart uploads exist; inspect manually')
    require(not versioning.get('Status') and not versions.get('DeleteMarkers'),'Versioning or delete markers exist; inspect manually')
    vv=versions.get('Versions',[])
    require(all(v.get('VersionId')=='null' and v.get('IsLatest') is True for v in vv) and (not vv or sorted(v['Key'] for v in vv)==sorted(keys)),'Unexpected object versions; inspect manually')
    require(len(query_ids)==len(expected_ids)==30 and set(query_ids)==set(expected_ids),'Unexpected workgroup executions; inspect manually')


def plan_state():
    p=c.aws('freetier','get-account-plan-state'); require(p['accountPlanType']=='FREE' and p['accountPlanStatus']=='ACTIVE','Free plan not active; investigate manually')
    return dict(plan=p['accountPlanType'],status=p['accountPlanStatus'],reported_remaining_credits=p['accountPlanRemainingCredits'])


def preview(bucket,b,a):
    plan=plan_state(); credits,pointer=c.preflight(bucket,a['rewrite']['after_snapshot']); owner=c.aws('sts','get-caller-identity')['Account'] # all S3 reads bind expected owner
    def s3(op): return c.aws('s3api',op,'--bucket',bucket,'--expected-bucket-owner',owner)
    tables=[v['Name'] for v in c.aws('glue','get-tables','--database-name',c.DATABASE)['TableList']]
    objects=s3('list-objects-v2').get('Contents',[]); keys=[v['Key'] for v in objects]
    uploads=s3('list-multipart-uploads').get('Uploads',[]); versioning=s3('get-bucket-versioning'); versions=s3('list-object-versions')
    ids=c.aws('athena','list-query-executions','--work-group',c.WORKGROUP).get('QueryExecutionIds',[])
    expected=[v['query_execution_id'] for report in (b,a) for v in report['runs']]
    validate_inventory(tables,keys,uploads,versioning,versions,ids,expected)
    require(c.get_pointer(bucket)==pointer,'Metadata changed during inventory')
    return dict(kind='cloud_cleanup_preview',passed=True,execution_authorized=False,bucket=bucket,database=c.DATABASE,table=c.TABLE,workgroup=c.WORKGROUP,region=c.REGION,object_count=len(objects),object_bytes=sum(v['Size'] for v in objects),inventory_sha256=m.digest(sorted((v['Key'],v['Size'],v.get('ETag','')) for v in objects)),query_count=len(ids),versioning='not_enabled',multipart_uploads=0,plan=plan,limitations=['Read-only inventory, not deletion authorization; no concurrent writers allowed.','Bucket contents and workgroup history may change after inspection.'])


def verify_cleanup(bucket):
    p=plan_state()
    buckets={v['Name'] for v in c.aws('s3api','list-buckets').get('Buckets',[])}
    dbs={v['Name'] for v in c.aws('glue','get-databases')['DatabaseList']}
    groups={v['Name'] for v in c.aws('athena','list-work-groups')['WorkGroups']}
    checks=dict(bucket_absent=bucket not in buckets,database_absent=c.DATABASE not in dbs,workgroup_absent=c.WORKGROUP not in groups,primary_workgroup_present='primary' in groups)
    require(all(checks.values()), f'Cleanup incomplete: {json.dumps(checks)}')
    return dict(kind='cloud_cleanup_verification',passed=True,checks=checks,plan=p,invoice_verified=False,limitations=['Checks authenticated account bucket listing and regional catalog/workgroup listings only.','No invoice evidence; billing may lag.'])


def main():
    p=argparse.ArgumentParser(description=__doc__); g=p.add_mutually_exclusive_group(required=True); g.add_argument('--report',action='store_true'); g.add_argument('--preview-cleanup',action='store_true'); g.add_argument('--verify-cleanup',action='store_true'); args=p.parse_args()
    f,b,a,x=[m.read(Path('artifacts')/name) for name in SOURCES]; s=build(f,b,a,x); OUT.mkdir(parents=True,exist_ok=True)
    if args.report:
        require(not any((OUT/n).exists() for n in ('c06-summary.json','cloud-validation-report.md','cloud-query-comparison.csv')),'Report already exists')
        write(OUT/'c06-summary.json',s)
        with (OUT/'cloud-validation-report.md').open('x') as h: h.write(markdown(s))
        with (OUT/'cloud-query-comparison.csv').open('x',newline='') as h:
            w=csv.DictWriter(h,fieldnames=list(s['per_query'][0])); w.writeheader(); w.writerows(s['per_query'])
        print('C06 CLOUD EVIDENCE REPLAY PASSED')
    elif args.preview_cleanup:
        require((OUT/'c06-summary.json').exists() and m.read(OUT/'c06-summary.json')==s,'Generate verified report first')
        require(not (OUT/'cleanup-preview.json').exists(),'Preview already exists; inspect it first')
        write(OUT/'cleanup-preview.json',preview(resource_env(),b,a)); print('C06 READ-ONLY CLEANUP INVENTORY PASSED')
    else:
        require((OUT/'cleanup-preview.json').exists(),'Missing inventory; inspect manually'); bucket=resource_env(); require(m.read(OUT/'cleanup-preview.json')['bucket']==bucket,'Inventory mismatch')
        write(OUT/'cleanup-verification.json',verify_cleanup(bucket)); print('C06 RESOURCE ABSENCE VERIFIED')

if __name__=='__main__': main()
