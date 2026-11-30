"""Replay frozen synthetic evidence through installed CLI and a fresh DuckDB database."""
import argparse
import json
import math
from pathlib import Path
import subprocess
import sys
import tempfile
from contextlib import closing

ROOT=Path(__file__).resolve().parents[1]
FIX=ROOT/'tests'/'fixtures'/'replay'

def read(path): return json.loads(Path(path).read_text())
def require(condition, message):
    if not condition: raise ValueError(message)
def approx(a,b):
    if isinstance(a,float) and isinstance(b,float): return math.isclose(a,b,abs_tol=1e-12,rel_tol=1e-12)
    if isinstance(a,dict) and isinstance(b,dict): return a.keys()==b.keys() and all(approx(a[k],b[k]) for k in a)
    if isinstance(a,list) and isinstance(b,list): return len(a)==len(b) and all(approx(x,y) for x,y in zip(a,b))
    return a==b

def verify_db(db, profile_source, inspection_source, profiles):
    import duckdb
    with closing(duckdb.connect(str(db),read_only=True)) as con:
        observations=con.execute('SELECT snapshot_id,data_files,data_bytes,physical_data_records,scope_count,fragmented_scope_count FROM inspections WHERE source_id=? ORDER BY data_files DESC',[inspection_source]).fetchall()
        require(observations==[('7564296427297794573',48,1035230,120000,4,4),('1063341355660408928',4,934164,120000,4,0)], 'Inspection metrics mismatch')
        scopes=con.execute('SELECT count(*) FROM inspection_scopes s JOIN inspections i ON s.inspection_id=i.inspection_id WHERE i.source_id=?',[inspection_source]).fetchone()[0]
        require(scopes==8,'Expected eight scopes')
        stored=con.execute('SELECT report_json,profile_gate,js_divergence_bits FROM workload_profiles WHERE source_id=?',[profile_source]).fetchall()
        require(len(stored)==3,'Expected three profiles')
        for report in profiles:
            matches=[row for row in stored if approx(json.loads(row[0]),report)]
            require(len(matches)==1 and matches[0][1]==report['profile_gate'] and approx(matches[0][2],report['js_divergence_bits']), 'Profile mismatch')
    print('[PASS] DuckDB inspections, partition scopes and workload profiles')

def run_replay():
    with tempfile.TemporaryDirectory(prefix='lakedoctor-replay-') as tmp:
        work=Path(tmp); db=work/'replay.duckdb'
        def cli(*args):
            result=subprocess.run([sys.executable,'-m','lakedoctor',*map(str,args)],cwd=work,check=True,capture_output=True,text=True)
            return result.stdout
        ingest=('store','--db',db,'ingest','--source-id','replay',FIX/'m01-before.json',FIX/'m01-after.json')
        first=json.loads(cli(*ingest)); again=json.loads(cli(*ingest))
        require([r['status'] for r in first]==['inserted','inserted'] and [r['status'] for r in again]==['unchanged','unchanged'],'Inspection retry failed')
        ids=[r['inspection_id'] for r in first]
        require(len(json.loads(cli('store','--db',db,'list')))==2,'List failed')
        comparison=json.loads(cli('store','--db',db,'compare','--before',ids[0],'--after',ids[1]))
        require(comparison['delta_after_minus_before']['data_files']==-44,'Compare failed')
        sql=work/'m03-workload.json'
        cli('analyze-sql','--input',ROOT/'benchmarks/fixtures/m03_workload.jsonl','--schema',ROOT/'configs/m03_schema.json','--output',sql)
        require(read(sql)==read(FIX/'m03-workload.json'),'SQL replay differs')
        profiles=[]
        for scenario in ('stable','drift','low_coverage'):
            out=work/f'm04-{scenario}.json'
            args=('profile','--input',sql,'--schedule',ROOT/'benchmarks/fixtures/m04_schedule.json','--scenario',scenario,'--output',out,'--db',db,'--source-id','replay')
            first=cli(*args); again=cli(*args)
            require('"status": "inserted"' in first and '"status": "unchanged"' in again,'Profile retry failed')
            report=read(out); require(approx(report,read(FIX/out.name)),'Profile replay differs'); profiles.append(report)
        verify_db(db,'replay','replay',profiles)
        # Replay exact downstream provenance from frozen profiles, avoiding cross-platform floating-point digest changes.
        for scenario in ('stable','drift','low_coverage','sort-scenario'):
            profile='stable' if scenario=='sort-scenario' else scenario
            common=('--inspection',FIX/'m01-before.json','--layout',FIX/'m05-layout.json','--profile',FIX/f'm04-{profile}.json','--tariff',ROOT/'configs/exp005_tariffs.json')
            out=work/f'm05-{scenario}.json'
            target=('--target-file-bytes','65536') if scenario=='sort-scenario' else ()
            cli('estimate',*common,*target,'--output',out); require(read(out)==read(FIX/out.name),'M05 replay differs: '+scenario)
            plan=work/f'm06-{scenario}.json'
            cli('recommend',*common,'--estimate',out,'--budget-micro-usd','1250000','--output',plan); require(read(plan)==read(FIX/plan.name),'M06 replay differs: '+scenario)
            if scenario=='sort-scenario':
                scaled=work/'m06-scaled.json'
                cli('recommend',*common,'--estimate',out,'--budget-micro-usd','1250000','--byte-scale','1024','--query-multiplier','100','--output',scaled)
                require(read(scaled)==read(FIX/scaled.name),'Scaled plan replay differs')
        print('[PASS] M03 SQL, M04 profiles, four M05 estimates and five M06 plans')
    subprocess.run([sys.executable,str(ROOT/'scripts/verify_exp001_inspection.py'),'--exp001',str(FIX/'exp001-9364d3c0267a.json'),'--before',str(FIX/'m01-before.json'),'--after',str(FIX/'m01-after.json')],check=True)
    subprocess.run([sys.executable,str(ROOT/'scripts/m08_verify_execution.py'),str(FIX/'m07-execution.json')],check=True)
    print('M08 OFFLINE REPLAY PASSED')

def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('--existing-db',type=Path); a=p.parse_args()
    if a.existing_db:
        verify_db(a.existing_db,'m04-synthetic','exp001-9364d3c0267a',[read(FIX/f'm04-{x}.json') for x in ('stable','drift','low_coverage')]); print('M04 EXISTING DATABASE VALIDATED')
    else: run_replay()
if __name__=='__main__': main()
