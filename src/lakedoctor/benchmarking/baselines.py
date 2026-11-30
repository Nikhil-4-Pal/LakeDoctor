"""Deterministic baseline ranking over frozen B01 training inputs only."""
from fractions import Fraction
from math import ceil
from .fixture import digest, specification, workload

POLICIES = ('no_maintenance', 'threshold', 'largest_first', 'frequency_first')
DEFAULT_BUDGET = 15 * 1024**2


def validate_inputs(report, spec, schema, queries, schedule):
    if spec != specification() or (schema, queries, schedule) != workload(spec)[:3]:
        raise ValueError('unsupported or modified B01 specification/training inputs')
    if report.get('schema_version') != 1 or report.get('kind') != 'benchmark_fixture' or report.get('passed') is not True:
        raise ValueError('B01 fixture not validated')
    checks = report.get('checks', {})
    required = {'scope_coverage','exact_logical_fixture','metadata_records_match','complete_file_metrics','key_distribution','snapshot_unchanged'}
    if set(checks) != required or not all(v is True for v in checks.values()):
        raise ValueError('incomplete fixture checks')
    for name, value in [('specification',spec),('schema',schema),('queries',queries),('training',schedule)]:
        if report.get(name+'_sha256') != digest(value):
            raise ValueError('input digest mismatch: '+name)
    sid = report.get('snapshot_id')
    if not isinstance(sid,str) or not sid.isascii() or not sid.isdigit() or not 0 < int(sid) < 2**63:
        raise ValueError('invalid snapshot ID')
    if report.get('table') != spec['table']:
        raise ValueError('table mismatch')
    expected = {s['event_date']: s for s in spec['scopes']}
    physical = report['physical']; logical = report['logical']
    if set(expected) != set(physical) or set(expected) != set(logical):
        raise ValueError('scope mismatch')
    for day, s in expected.items():
        p = physical[day]; l = logical[day]
        if any(type(p[k]) is not int or p[k] <= 0 for k in ('files','bytes','records')) or type(p['small_files']) is not int or not 0 <= p['small_files'] <= p['files']:
            raise ValueError('invalid physical metadata')
        if p['records'] != s['rows'] or l['rows'] != s['rows'] or l['unique_ids'] != s['rows'] or l['invalid_rows'] != 0 or l['min_id'] != s['start_id'] or l['max_id'] != s['end_id']-1:
            raise ValueError('record mismatch')
    if (sum(p['files'] for p in physical.values()),sum(p['bytes'] for p in physical.values()),sum(p['records'] for p in physical.values())) != (report['total_files'],report['total_bytes'],report['total_rows']):
        raise ValueError('aggregate mismatch')


def scope_metrics(report, spec, schedule):
    # B01's exact frozen query catalog: q01..q08 scoped, q09/q10 global.
    # The validated workload() contract avoids parsing arbitrary SQL here.
    counts = {f'q{i:02}':0 for i in range(1,11)}
    for event in schedule['scenarios']['training']['events']:
        counts[event['query_id']] += 1
    out=[]
    for i,s in enumerate(spec['scopes'],1):
        day=s['event_date']; p=report['physical'][day]; ideal=ceil(p['bytes']/spec['target_file_bytes'])
        out.append(dict(partition=day, input_bytes=p['bytes'], files=p['files'], small_files=p['small_files'], idealized_files=ideal,
                        scoped_queries=counts[f'q{i:02}'], global_queries=counts['q09']+counts['q10'],
                        touching_queries=counts[f'q{i:02}']+counts['q09']+counts['q10']))
    return out


def select(policy, scopes, budget):
    if policy not in POLICIES or type(budget) is not int or budget < 0:
        raise ValueError('invalid policy or budget')
    if len({s['partition'] for s in scopes}) != len(scopes):
        raise ValueError('duplicate partition')
    if any(type(s['input_bytes']) is not int or s['input_bytes'] <= 0 or type(s['idealized_files']) is not int or s['idealized_files']<=0 or type(s['files']) is not int or s['files']<=0 or type(s['small_files']) is not int or not 0<=s['small_files']<=s['files'] or type(s['touching_queries']) is not int or s['touching_queries']<0 for s in scopes):
        raise ValueError('invalid scope metrics')
    eligible=[s for s in scopes if s['files']>1]
    if policy=='no_maintenance': ranked=[]
    elif policy=='threshold':
        # At least half small files and at least 2x ideal count.
        ranked=sorted((s for s in eligible if 2*s['small_files']>=s['files'] and s['files']>=2*s['idealized_files']),key=lambda s:(-Fraction(s['files'],s['idealized_files']),s['partition']))
    elif policy=='largest_first': ranked=sorted(eligible,key=lambda s:(-s['input_bytes'],s['partition']))
    else: ranked=sorted(eligible,key=lambda s:(-s['touching_queries'],s['partition']))
    remaining=budget; selected=[]; rejected=[]
    for s in ranked:
        if s['input_bytes']<=remaining:
            selected.append(dict(partition=s['partition'],action='sort',input_bytes=s['input_bytes'])); remaining-=s['input_bytes']
        else: rejected.append(s['partition'])
    return dict(policy=policy,ranked_partitions=[s['partition'] for s in ranked],selected=selected,budget_rejected=rejected,
                input_bytes_used=budget-remaining,input_bytes_remaining=remaining)


def build(report,spec,schema,queries,schedule,budget=DEFAULT_BUDGET):
    validate_inputs(report,spec,schema,queries,schedule)
    scopes=scope_metrics(report,spec,schedule)
    return dict(schema_version=1,kind='benchmark_baseline_plans',run_id=report['run_id'],table=report['table'],snapshot_id=report['snapshot_id'],
                fixture_sha256=digest(report),training_sha256=digest(schedule),target_file_bytes=spec['target_file_bytes'],budget_input_bytes=budget,
                execution_authorized=False,scopes=scopes,plans=[select(p,scopes,budget) for p in POLICIES],
                limitations=['Synthetic submitted-query counts, not measured executions.','Budget is original compressed rewrite-input bytes, not USD or elapsed time.','Common sort action isolates partition selection; native output and actual costs not yet measured.','Threshold defaults are uncalibrated; no held-out data used for planning.'])
