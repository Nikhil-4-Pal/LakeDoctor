import copy
from pathlib import Path
import sys
import unittest
import uuid
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'benchmarks'/'experiments'))
import c04_cloud_maintenance as m
import c03_athena_telemetry as c

class TestCloudMaintenance(unittest.TestCase):
    def layouts(self):
        before=[dict(day=m.DAY,path='a',size=20,records=60000,lo=1,hi=10000),dict(day=m.DAY,path='b',size=20,records=60000,lo=1,hi=10000),dict(day=m.CONTROL,path='c',size=40,records=120000,lo=1,hi=10000)]
        after=[dict(day=m.DAY,path='d',size=19,records=60000,lo=1,hi=5000),dict(day=m.DAY,path='e',size=19,records=60000,lo=5001,hi=10000),before[2].copy()]
        metrics=[dict(rewritten_data_files_count=2,added_data_files_count=2,rewritten_bytes_count=40,failed_data_files_count=0)]
        return before,after,metrics

    def records(self):
        exp={k:[1,2,3,64] for k in c.FILTERS}; order=list(c.FILTERS); runs=[]
        for r in range(3):
            for k in order[r:]+order[:r]:
                runs.append(dict(query=k,ordinal=len(runs)+1,repeat=r+1,query_execution_id=str(uuid.uuid4()),result=exp[k],scan_bytes=100,engine_ms=1,total_ms=2,modeled_billable_bytes=10*c.MIB))
        return runs,exp

    def test_candidate_overlap(self):
        b,a,_=self.layouts(); self.assertEqual(m.candidate_bytes(b),dict(full=80,partition=40,narrow_p1=40,narrow_p2=40,global_point=80)); self.assertEqual(m.candidate_bytes(a),dict(full=78,partition=38,narrow_p1=19,narrow_p2=40,global_point=59))

    def test_valid_transition(self):
        b,a,x=self.layouts(); bs,ats=m.transition(b,a,x); self.assertEqual(bs[m.DAY]['bytes'],40); self.assertEqual(ats[m.DAY]['bytes'],38)

    def test_untreated_partition_rejected(self):
        b,a,x=self.layouts(); a[2]['size']+=1
        with self.assertRaises(RuntimeError): m.transition(b,a,x)

    def test_rewrite_metrics_rejected(self):
        b,a,x=self.layouts(); x[0]['failed_data_files_count']=1
        with self.assertRaises(RuntimeError): m.transition(b,a,x)

    def test_invalid_layout(self):
        b,_,_=self.layouts(); b[0]['hi']=0
        with self.assertRaises(RuntimeError): m.layout_summary(b)

    def test_run_validation(self):
        r,e=self.records(); self.assertEqual(m.validate_runs(r,e),c.summarize(r))
        for key,value in [('repeat',2),('result',[0,0,0,0]),('modeled_billable_bytes',0),('query_execution_id',r[1]['query_execution_id'])]:
            bad=copy.deepcopy(r);bad[0][key]=value
            with self.assertRaises(RuntimeError): m.validate_runs(bad,e)

    def test_signed_comparison(self):
        r,e=self.records(); old=m.validate_runs(r,e); new=copy.deepcopy(old); new['full']['median_scan_bytes']=120;new['narrow_p1']['median_scan_bytes']=50
        b,a,_=self.layouts(); result=m.compare(old,new,m.candidate_bytes(b),m.candidate_bytes(a)); self.assertEqual(result['full']['scan_reduction_fraction'],-.2); self.assertEqual(result['narrow_p1']['scan_reduction_fraction'],.5);self.assertEqual(result['narrow_p1']['billable_before'],result['narrow_p1']['billable_after'])

    def test_baseline_hash_guard(self):
        f=dict(schema_version=1,kind='cloud_iceberg_smoke',region=c.REGION,database=c.DATABASE,table=c.TABLE,rows=c.ROWS,format_version=2,append_batches=4,missing_rows=0,extra_rows=0,passed=True,glue_metadata_pointer_verified=True,s3_active_objects_verified=True,snapshot_id='123',partitions={m.DAY:dict(records=120000,files=12,bytes=100),m.CONTROL:dict(records=120000,files=12,bytes=100)},files=24,active_data_bytes=200)
        r,e=self.records(); b=dict(schema_version=1,kind='cloud_athena_baseline',region=c.REGION,database=c.DATABASE,table=c.TABLE,snapshot_id='123',fixture_sha256=m.digest(f),passed=True,queries=c.queries('123'),expected=e,runs=r,summary=c.summarize(r),total_scan_bytes=1500,total_modeled_billable_bytes=150*c.MIB)
        with patch.object(c,'expected',return_value=e):
            m.validate_baseline(f,b); b['fixture_sha256']='wrong'
            with self.assertRaises(RuntimeError):m.validate_baseline(f,b)
