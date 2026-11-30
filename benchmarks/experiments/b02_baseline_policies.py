"""Freeze read-only benchmark baseline plans without accessing held-out data."""
import argparse
import json
from pathlib import Path
import sys
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'src'))
from lakedoctor.benchmarking.baselines import build, DEFAULT_BUDGET


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--fixture',type=Path,required=True)
    p.add_argument('--budget-input-bytes',type=int,default=DEFAULT_BUDGET)
    p.add_argument('--output',type=Path,required=True)
    a=p.parse_args(); folder=a.fixture.parent
    def read(name): return json.loads((folder/name).read_text())
    queries=[json.loads(line) for line in (folder/'queries.jsonl').read_text().splitlines() if line.strip()]
    result=build(json.loads(a.fixture.read_text()),read('specification.json'),read('schema.json'),queries,read('training-schedule.json'),a.budget_input_bytes)
    a.output.parent.mkdir(parents=True,exist_ok=True)
    with a.output.open('x') as f: json.dump(result,f,indent=2,allow_nan=False); f.write('\n')
    for plan in result['plans']:
        print(plan['policy'],[x['partition'] for x in plan['selected']],plan['input_bytes_used'])
    print('Report:',a.output)
    print('B02 BASELINE PLANNING PASSED')

if __name__=='__main__': main()
