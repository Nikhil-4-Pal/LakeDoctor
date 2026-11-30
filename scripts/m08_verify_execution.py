"""Independently reconcile an M07 summary and optionally inspect retained snapshots."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile


def require(condition, message):
    if not condition:
        raise ValueError(message)


def validate(report):
    require(report['kind']=='sandbox_execution_validation' and report['schema_version']==1 and report['passed'] is True, 'Invalid execution report')
    keys={'fixture_rows','m06_advisory_rejected','missing_opt_in_rejected','tampered_plan_rejected','stale_plan_rejected','end_to_end_equivalence','main_still_final_snapshot','both_actions_validated'}
    require(set(report['checks'])==keys and all(v is True for v in report['checks'].values()), 'Missing or failed checks')
    require(report['rows']==240000 and report['table']=='local.lakedoctor.sandbox_transactions', 'Unexpected fixture')
    expected={'schema_equal':True,'before_count':report['rows'],'after_count':report['rows'],'removed_rows':0,'added_rows':0}
    require(report['final_validation']==expected, 'Final logical validation failed')
    prev, state=report['initial_snapshot'], report['initial']
    seen={prev}
    for name, day, other in [('binpack','1','2'),('sort','2','1')]:
        action=report['actions'][name]
        require(action['before_snapshot']==prev and action['before']==state, 'Broken snapshot chain')
        require(action['after_snapshot'] not in seen, 'Repeated snapshot')
        require(action['passed'] is True and all(v is True for v in action['checks'].values()), 'Action checks failed')
        require(action['logical_validation']==expected, 'Logical validation failed')
        require(action['before'][other]==action['after'][other], 'Untouched partition totals changed')
        for phase in ('before','after'):
            require(set(action[phase])=={'1','2'} and all(s['records']==120000 for s in action[phase].values()), 'Partition records changed')
        metrics=action['procedure_metrics']; require(len(metrics)==1, 'Unexpected procedure result')
        m=metrics[0]; b=action['before'][day]; a=action['after'][day]
        require(m['rewritten_data_files_count']==b['files'] and m['added_data_files_count']==a['files'] and m['rewritten_bytes_count']==b['bytes'] and m['failed_data_files_count']==0 and m['removed_delete_files_count']==0, 'Rewrite metrics mismatch')
        prev,state=action['after_snapshot'],action['after']; seen.add(prev)
    require(prev==report['final_snapshot'] and state==report['final'], 'Final snapshot mismatch')
    return True


def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('report',type=Path); p.add_argument('--inspect',action='store_true'); a=p.parse_args()
    report=json.loads(a.report.read_text()); validate(report); print('[PASS] M07 summary reconciled')
    if a.inspect:
        # Only read a fixture that exists under this working directory.
        warehouse=Path(report['warehouse']).resolve(strict=True)
        root=(Path.cwd()/'warehouse'/'m07').resolve(strict=True)
        require(warehouse.parent==root and warehouse.name==report['run_id'], 'Unexpected sandbox warehouse')
        with tempfile.TemporaryDirectory(prefix='ld-historical-') as tmp:
            for phase in ('initial','final'):
                out=Path(tmp)/f'{phase}.json'
                subprocess.run([sys.executable,'-m','lakedoctor','inspect','--warehouse',str(warehouse),'--table',report['table'],'--snapshot-id',report[phase+'_snapshot'],'--target-file-bytes','1048576','--small-file-bytes','524288','--output',str(out)],check=True)
                actual=json.loads(out.read_text()); expected=report[phase]
                require(actual['snapshot_id']==report[phase+'_snapshot'], 'Wrong snapshot read')
                for field, key in [('data_files','files'),('data_bytes','bytes'),('physical_data_records','records')]:
                    require(actual['totals'][field]==sum(s[key] for s in expected.values()), f'{phase} {field} mismatch')
                scopes={str(s['partition']['event_day']):s for s in actual['scopes']}
                require(set(scopes)==set(expected), 'Scope mismatch')
                for day, values in expected.items():
                    require(all(scopes[day][field]==values[key] for field,key in [('data_files','files'),('data_bytes','bytes'),('physical_data_records','records')]), 'Scope totals mismatch')
                print(f'[PASS] Retained {phase} snapshot inspected')
    print('M07 EVIDENCE VERIFICATION PASSED')

if __name__=='__main__': main()
