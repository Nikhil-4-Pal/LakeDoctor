"""Estimate independent maintenance candidates without Spark or rewrites."""
import argparse,json,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from lakedoctor.advisor.estimation import estimate

def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('inspection','layout','profile','tariff','output'): p.add_argument('--'+name,type=Path,required=True)
    p.add_argument('--target-file-bytes',type=int)
    a=p.parse_args(); read=lambda path:json.loads(path.read_text())
    if a.output.exists(): p.error('Output exists; choose a new filename')
    result=estimate(*(read(getattr(a,k)) for k in ('inspection','layout','profile','tariff')),target_bytes=a.target_file_bytes)
    a.output.parent.mkdir(parents=True,exist_ok=True)
    with a.output.open('x') as f: json.dump(result,f,indent=2,allow_nan=False); f.write('\n')
    print(json.dumps({'status':result['status'],'gate_reasons':result['gate_reasons'],'candidates':len(result['candidates']),'positive':sum(c['decision']=='positive_scenario' for c in result['candidates'])},sort_keys=True))
    print('Report:',a.output)

if __name__=='__main__': main()
