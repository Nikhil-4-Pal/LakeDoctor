import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'benchmarks'/'experiments'))
import c06_cloud_closeout as c

class CloudCloseoutTest(unittest.TestCase):
    def inventory(self, **changes):
        d=dict(tables=[c.c.TABLE],keys=['warehouse/'+c.c.TABLE+'/data/a.parquet','athena-results/a.csv'],uploads=[],versioning={},versions={},query_ids=[str(i) for i in range(30)],expected_ids=[str(i) for i in range(30)])
        d.update(changes); return c.validate_inventory(**d)
    def test_signed_reduction(self):
        self.assertEqual(c.reduction(100,110),-.1)
        with self.assertRaises(RuntimeError): c.reduction(0,1)
    def test_expected_inventory(self): self.inventory()
    def test_null_versions(self):
        self.inventory(versions={'Versions':[{'Key':k,'VersionId':'null','IsLatest':True} for k in ['warehouse/'+c.c.TABLE+'/data/a.parquet','athena-results/a.csv']]})
    def test_unexpected_table(self):
        with self.assertRaises(RuntimeError): self.inventory(tables=[c.c.TABLE,'other'])
    def test_unexpected_key(self):
        with self.assertRaises(RuntimeError): self.inventory(keys=['other/data'])
    def test_versioned_and_multipart(self):
        for changes in ({'versioning':{'Status':'Enabled'}},{'versions':{'DeleteMarkers':[{}]}},{'uploads':[{}]}):
            with self.subTest(changes=changes), self.assertRaises(RuntimeError): self.inventory(**changes)
    def test_query_mismatch(self):
        with self.assertRaises(RuntimeError): self.inventory(query_ids=['extra']*30)
    def test_env_scope(self):
        with patch.dict(os.environ,{'LD_DATABASE':c.c.DATABASE,'LD_WORKGROUP':c.c.WORKGROUP,'LD_BUCKET':'lakedoctor-benchmark-'+'a'*16},clear=True):
            self.assertEqual(c.resource_env(),'lakedoctor-benchmark-'+'a'*16)
            with patch.dict(os.environ,{'AWS_SESSION_TOKEN':'unexpected'}):
                with self.assertRaises(RuntimeError): c.resource_env()

if __name__=='__main__': unittest.main()
