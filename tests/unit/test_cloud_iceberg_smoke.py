import importlib.util
from pathlib import Path
import unittest

path = Path(__file__).resolve().parents[2] / 'benchmarks/experiments/c02_cloud_iceberg.py'
spec = importlib.util.spec_from_file_location('c02_cloud_iceberg',path)
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

class CloudSmokeTests(unittest.TestCase):
    def test_free_plan(self):
        self.assertEqual(m.validate_plan({'accountPlanType':'FREE','accountPlanStatus':'ACTIVE','accountPlanRemainingCredits':{'unit':'USD','amount':100}}),100)
    def test_paid_plan(self):
        with self.assertRaises(RuntimeError):
            m.validate_plan({'accountPlanType':'PAID','accountPlanStatus':'ACTIVE','accountPlanRemainingCredits':{'unit':'USD','amount':100}})
    def test_credit_floor(self):
        with self.assertRaises(RuntimeError):
            m.validate_plan({'accountPlanType':'FREE','accountPlanStatus':'ACTIVE','accountPlanRemainingCredits':{'unit':'USD','amount':90}})
    def test_metadata_snapshot(self):
        v={'format-version':2,'location':'s3://example/table','current-snapshot-id':123}
        m.validate_metadata(v,'s3://example/table','123')
        with self.assertRaises(RuntimeError):
            m.validate_metadata(v,'s3://example/table','124')
    def test_files(self):
        files=[{'content':0,'file_format':'PARQUET','file_path':f's3://example/table/{d}-{i}.parquet','event_date':d,'record_count':30000,'file_size_in_bytes':100} for d in ('2026-01-01','2026-01-02') for i in range(4)]
        self.assertEqual(m.validate_files(files,'s3://example/table')['2026-01-01']['records'],120000)
        files[0]['file_path']='s3://other/table/a.parquet'
        with self.assertRaises(RuntimeError):
            m.validate_files(files,'s3://example/table')
