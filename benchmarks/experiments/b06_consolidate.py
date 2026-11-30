"""Reconcile B01–B05 and export deterministic Markdown, JSON, CSV and SVG."""
import argparse,json,sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]; sys.path.insert(0,str(ROOT/'src'))
from lakedoctor.benchmarking.reporting import build, markdown, csv_text, sweep_rows, budget_svg

def read(p): return json.loads(p.read_text())
def main():
    p=argparse.ArgumentParser(description=__doc__)
    for n in ('fixture','baselines','comparison','robustness','sensitivity','output-dir'):
        p.add_argument('--'+n,type=Path,required=True)
    a=p.parse_args(); folder=a.fixture.parent
    if a.output_dir.exists(): p.error('output directory exists; choose a fresh directory')
    f,b,c,r,s=map(read,(a.fixture,a.baselines,a.comparison,a.robustness,a.sensitivity))
    q=[json.loads(l) for l in (folder/'queries.jsonl').read_text().splitlines() if l.strip()]
    report=build(f,b,read(a.comparison.with_name('b03-frozen-plan.json')),c,r,s,read(folder/'specification.json'),read(folder/'schema.json'),q,read(folder/'training-schedule.json'),read(folder/'heldout.json'))
    outputs={'b06-summary.json':json.dumps(report,indent=2,allow_nan=False)+'\n','benchmark-report.md':markdown(report,s),'budget-sweep.csv':csv_text(sweep_rows(s)),'prediction-probes.csv':csv_text(s['prediction']['probes']),'physical-rewrites.csv':csv_text(report['physical']),'budget-sensitivity.svg':budget_svg(s)}
    a.output_dir.mkdir(parents=True,exist_ok=False)
    for name,content in outputs.items():
        with (a.output_dir/name).open('x',encoding='utf-8',newline='') as fh: fh.write(content)
    print('Reconciled:',report['sweep']['evaluations'],'policy evaluations'); print('Report:',a.output_dir/'b06-summary.json'); print('B06 CONSOLIDATED BENCHMARK VALIDATION PASSED')
if __name__=='__main__': main()
