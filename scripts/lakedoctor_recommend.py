"""Produce a read-only, snapshot-bound recommendation from M05 evidence."""
import argparse,json,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from lakedoctor.advisor.recommendation import recommend

def main():
    p=argparse.ArgumentParser(description=__doc__)
    for n in ('inspection','layout','profile','tariff','estimate','output'): p.add_argument('--'+n,type=Path,required=True)
    p.add_argument('--budget-micro-usd',type=int,required=True)
    p.add_argument('--byte-scale',type=int,default=1); p.add_argument('--query-multiplier',type=int,default=1)
    p.add_argument('--max-combinations',type=int,default=100000)
    a=p.parse_args()
    if a.output.exists(): p.error('Output exists; choose a new filename')
    result=recommend(*(json.loads(getattr(a,k).read_text()) for k in ('inspection','layout','profile','tariff','estimate')),budget_micro_usd=a.budget_micro_usd,byte_scale=a.byte_scale,query_multiplier=a.query_multiplier,max_combinations=a.max_combinations)
    a.output.parent.mkdir(parents=True,exist_ok=True)
    with a.output.open('x') as f: json.dump(result,f,indent=2,allow_nan=False); f.write('\n')
    print(json.dumps({k:result.get(k) for k in ('status','reason','selected','cost_micro_usd','net_micro_usd','optimality_proven')},sort_keys=True))
    print('Report:',a.output)

if __name__=='__main__': main()
