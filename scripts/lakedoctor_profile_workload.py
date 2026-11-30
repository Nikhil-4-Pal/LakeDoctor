"""Profile timestamped M03 statement references; optionally persist in DuckDB."""
import argparse
import json
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from lakedoctor.workload.profiling import profile


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input',type=Path,required=True); p.add_argument('--schedule',type=Path,required=True)
    p.add_argument('--scenario',required=True); p.add_argument('--output',type=Path,required=True)
    p.add_argument('--db',type=Path); p.add_argument('--source-id')
    args=p.parse_args()
    if bool(args.db)!=bool(args.source_id): p.error('--db and --source-id must be supplied together')
    manifest=json.loads(args.schedule.read_text()); config=manifest['scenarios'][args.scenario]
    report=profile(json.loads(args.input.read_text()),config['events'],table=manifest['table'],as_of=manifest['as_of'],evidence_kind=manifest['evidence_kind'],**manifest['config'])
    args.output.parent.mkdir(parents=True,exist_ok=True)
    # Permit exact reruns so a failed DB import can be retried without deleting evidence.
    if args.output.exists():
        if json.loads(args.output.read_text())!=report: raise ValueError('Output exists with different profile')
    else:
        with args.output.open('x') as f: json.dump(report,f,indent=2,allow_nan=False); f.write('\n')
    print(json.dumps({'scenario':args.scenario,'gate':report['profile_gate'],'js_divergence_bits':report['js_divergence_bits'],'reasons':report['gate_reasons']},sort_keys=True))
    if args.db:
        from lakedoctor.persistence.workload_store import store_profile
        print(json.dumps(store_profile(args.db,args.source_id,report),sort_keys=True))
    print(f'Report: {args.output}')

if __name__=='__main__': main()
