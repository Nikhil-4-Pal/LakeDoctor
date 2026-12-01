import copy
from decimal import Decimal as D
from pathlib import Path
import sys
import unittest
import uuid
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'benchmarks'/'experiments'))
import c05_cloud_economics as e
import c04_cloud_maintenance as m
import c03_athena_telemetry as c

class TestCloudEconomics(unittest.TestCase):
    def evidence(self):
        old=[dict(day=m.DAY,size=12*c.MIB,records=120000,lo=1,hi=10000),dict(day=m.CONTROL,size=12*c.MIB,records=120000,lo=1,hi=10000)]
        new=[dict(day=m.DAY,size=c.MIB,records=12000,lo=1,hi=1000),dict(day=m.DAY,size=10*c.MIB,records=108000,lo=1001,hi=10000),old[1].copy()]
        def layout(fs): return m.layout_summary([dict(x,path=str(i)) for i,x in enumerate(fs)])
        f=dict(snapshot_id='123',partitions=layout(old))
        exp={q:[1,2,3,64] for q in c.FILTERS}
        def runs(fs):
            out=[]; order=list(c.FILTERS); scans=m.candidate_bytes(fs)
            for i in range(3):
                for q in order[i:]+order[:i]:
                    n=scans[q]; out.append(dict(query=q,repeat=i+1,ordinal=len(out)+1,query_execution_id=str(uuid.uuid4()),result=exp[q],scan_bytes=n,engine_ms=1,total_ms=2,modeled_billable_bytes=c.billing_proxy(n)))
            return out
        def report(rs): return dict(runs=rs,summary=c.summarize(rs),total_scan_bytes=sum(x['scan_bytes'] for x in rs),total_modeled_billable_bytes=sum(x['modeled_billable_bytes'] for x in rs))
        b=dict(expected=exp,**report(runs(old)))
        r=dict(schema_version=1,kind='cloud_native_sort',passed=True,fixture_sha256=m.digest(f),baseline_sha256=m.digest(b),before_snapshot='123',after_snapshot='124',target=m.DAY,control=m.CONTROL,rows=c.ROWS,missing_rows=0,extra_rows=0,control_unchanged=True,old_snapshot_retained=True,s3_objects_verified=True,rewrite_seconds=1,before=layout(old),after=layout(new),before_layout=old,after_layout=new,candidate_before=m.candidate_bytes(old),candidate_after=m.candidate_bytes(new),metrics=[dict(rewritten_data_files_count=1,added_data_files_count=2,rewritten_bytes_count=12*c.MIB,failed_data_files_count=0,removed_delete_files_count=0)])
        a=dict(schema_version=1,kind='cloud_maintenance_comparison',passed=True,fixture_sha256=m.digest(f),baseline_sha256=m.digest(b),rewrite_sha256=m.digest(r),rewrite=r,queries=c.queries('124'),**report(runs(new)))
        a['comparison']=m.compare(b['summary'],a['summary'],r['candidate_before'],r['candidate_after']);return f,b,a

    def test_binary_tariff(self): self.assertEqual(e.usd(e.TIB),D('5'))
    def test_floor_masks_savings(self): self.assertEqual(c.billing_proxy(9*c.MIB),c.billing_proxy(c.MIB))
    def test_storage_full_retention(self): self.assertEqual(e.retention_cost(e.GIB,e.GIB,30,30),D('.025'))
    def test_storage_signed(self): self.assertEqual(e.retention_cost(2*e.GIB,e.GIB,30,0),D('-.025'))
    def test_storage_overlap(self): self.assertEqual(e.retention_cost(2*e.GIB,e.GIB,30,15),D(0))
    def test_break_even(self): self.assertEqual(e.break_even(D('.003'),D('.01')),4)
    def test_no_break_even(self): self.assertIsNone(e.break_even(D(0),D('.01')))
    def test_ratio_can_exceed_one(self): self.assertEqual(e.ratio_forecast(100,50,120),60)
    def test_invalid_ratio(self):
        with self.assertRaises(RuntimeError): e.ratio_forecast(0,50,120)
    @patch.object(m,'validate_baseline')
    def test_complete_build(self,_):
        f,b,a=self.evidence(); out=e.build(f,b,a); self.assertTrue(out['passed']);self.assertEqual(len(out['scenarios']),24); self.assertIsNone(out['totals']['actual_net_benefit_usd']);self.assertFalse(out['execution_authorized'])
    @patch.object(m,'validate_baseline')
    def test_reject_tamper(self,_):
        f,b,a=self.evidence();a['rewrite']['candidate_after']['full']+=1
        with self.assertRaises(RuntimeError):e.validate(f,b,a)
    @patch.object(m,'validate_baseline')
    def test_reject_reused_execution(self,_):
        f,b,a=self.evidence();a['runs'][0]['query_execution_id']=b['runs'][0]['query_execution_id']
        with self.assertRaises(RuntimeError):e.validate(f,b,a)
