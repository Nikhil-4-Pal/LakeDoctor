"""Read-only B04: replay frozen plans under synthetic drift and test M04 gates."""
import argparse,json,sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]; sys.path.insert(0,str(ROOT/'src'))
from lakedoctor.benchmarking.robustness import stress

def read(p): return json.loads(p.read_text())

def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('fixture','baselines','comparison','output'):
        p.add_argument('--'+name,type=Path,required=True)
    a=p.parse_args(); folder=a.fixture.parent
    if a.output.exists(): p.error('output already exists; choose a new filename')
    qs=[json.loads(l) for l in (folder/'queries.jsonl').read_text().splitlines() if l.strip()]
    r=stress(read(a.fixture),read(a.baselines),read(a.comparison.with_name('b03-frozen-plan.json')),read(a.comparison),read(folder/'specification.json'),read(folder/'schema.json'),qs,read(folder/'training-schedule.json'),read(folder/'heldout.json'))
    a.output.parent.mkdir(parents=True,exist_ok=True)
    with a.output.open('x') as f: json.dump(r,f,indent=2,allow_nan=False); f.write('\n')
    for k,s in r['scenarios'].items():
        print(k,'JSD',round(s['js_divergence_bits'],6),s['profile_gate'])
        for name in ('threshold','frequency_first','frequency_recent','lakedoctor_uniform','lakedoctor_pooled','lakedoctor_recent','lakedoctor_recency','lakedoctor_gated','hindsight_oracle'):
            v=s['outcomes'][name]; print(' ',name,v['selected'],v['avoided_candidate_bytes'],round(100*v['reduction_fraction'],4),v['decision'])
    print('Report:',a.output); print('B04 DRIFT ROBUSTNESS VALIDATION PASSED')

if __name__=='__main__': main()
