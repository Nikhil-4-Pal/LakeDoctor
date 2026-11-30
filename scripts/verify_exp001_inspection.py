"""Compare two inspection reports to EXP-001 recorded metadata."""
import argparse
import json
from pathlib import Path


def read(p): return json.loads(Path(p).read_text())


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--exp001',required=True); p.add_argument('--before',required=True); p.add_argument('--after',required=True)
    args=p.parse_args(); evidence=read(args.exp001)
    if evidence['experiment_id']!='EXP-001' or evidence['passed'] is not True: raise ValueError('Expected successful EXP-001')
    for phase in ('before','after'):
        actual=read(getattr(args,phase)); expected=evidence[phase]
        totals=actual['totals']
        expected_totals={'data_files':expected['data_file_count'],'data_bytes':expected['total_data_bytes'],
                         'physical_data_records':expected['total_records'],'small_files':expected['files_below_1_mib'],
                         'scope_count':expected['partition_count'],'delete_files':0,'unknown_content_files':0}
        if actual['thresholds']!={'target_file_bytes':8388608,'small_file_bytes':1048576}: raise ValueError('Unexpected thresholds')
        if actual['snapshot_id']!=str(expected['snapshot_id']): raise ValueError(f'{phase}: snapshot mismatch')
        for k,v in expected_totals.items():
            if totals[k]!=v: raise ValueError(f'{phase}: {k} expected {v}, got {totals[k]}')
        expected_parts={str(x['partition']['event_date']):(x['file_count'],x['record_count']) for x in expected['partitions']}
        actual_parts={str(x['partition']['event_date']):(x['data_files'],x['physical_data_records']) for x in actual['scopes']}
        if actual_parts!=expected_parts: raise ValueError(f'{phase}: partition mismatch')
        print(f'[PASS] {phase}: snapshot, counts, bytes, partition totals')
    print('LAKEDOCTOR DIAGNOSTICS INTEGRATION PASSED')


if __name__=='__main__': main()
