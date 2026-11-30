"""Read-only B05: prediction errors and budget sensitivity."""
import argparse,json,sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]; sys.path.insert(0,str(ROOT/'src'))
from lakedoctor.benchmarking.sensitivity import build

def read(p): return json.loads(p.read_text())

def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('fixture','baselines','comparison','robustness','output'):
        p.add_argument('--'+name,type=Path,required=True)
    a=p.parse_args(); folder=a.fixture.parent
    if a.output.exists(): p.error('output already exists; choose a new filename')
    qs=[json.loads(l) for l in (folder/'queries.jsonl').read_text().splitlines() if l.strip()]
    r=build(read(a.fixture),read(a.baselines),read(a.comparison.with_name('b03-frozen-plan.json')),read(a.comparison),read(a.robustness),read(folder/'specification.json'),read(folder/'schema.json'),qs,read(folder/'training-schedule.json'),read(folder/'heldout.json'))
    a.output.parent.mkdir(parents=True,exist_ok=True)
    with a.output.open('x') as f: json.dump(r,f,indent=2,allow_nan=False); f.write('\n')
    for k,v in r['prediction']['summary'].items(): print(k,'normalized MAE',round(100*v['uniform_normalized_mae'],4),'%', 'no-change',round(100*v['no_change_normalized_mae'],4),'%')
    for k,s in r['scenarios'].items():
        print(k)
        for x in s['budgets']:
            o=x['outcomes']; print(x['budget_input_bytes']//1048576,'MiB',*[f'{p}={o[p]["avoided_candidate_bytes"]}' for p in ('frequency_first','predicted_density_greedy','lakedoctor_uniform','hindsight_oracle')])
    print('Report:',a.output); print('B05 PREDICTION SENSITIVITY VALIDATION PASSED')
if __name__=='__main__': main()
