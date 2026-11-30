import unittest
from lakedoctor.diagnostics.health import summarize
from lakedoctor.diagnostics.iceberg import validate_table


def group(spec=0, partition='{"event_day":1}',content=0, files=4, size=400, records=40, small=4, small_size=400,lo=100,hi=100):
    return dict(spec_id=spec,partition_json=partition,content=content,files=files,bytes=size,records=records,small_files=small,small_bytes=small_size,min_bytes=lo,max_bytes=hi)


def report(*rows): return summarize(rows,target_bytes=1000,small_bytes=200)


class HealthTests(unittest.TestCase):
    def test_fragmentation(self):
        r=report(group()); self.assertTrue(r['scopes'][0]['fragmentation_signal']); self.assertEqual(r['totals']['data_bytes'],400)
    def test_one_small_file_not_fragmented(self):
        r=report(group(files=1,size=100,small=1,small_size=100)); self.assertFalse(r['scopes'][0]['fragmentation_signal'])
    def test_spec_isolation(self):
        r=report(group(spec=1),group(spec=2)); self.assertEqual(r['totals']['scope_count'],2)
    def test_delete_separation(self):
        r=report(group(),group(content=1),group(content=2)); self.assertEqual(r['totals']['physical_data_records'],40); self.assertEqual(r['totals']['delete_files'],8); self.assertTrue(r['scopes'][0]['unsupported_content'])
    def test_unknown_content(self):
        r=report(group(content=99)); self.assertEqual(r['totals']['unknown_content_files'],4); self.assertTrue(r['scopes'][0]['unsupported_content'])
    def test_empty(self):
        r=report(); self.assertEqual(r['totals']['data_files'],0); self.assertIsNone(r['totals']['mean_data_file_bytes'])
    def test_invalid(self):
        with self.assertRaises(ValueError): report(group(small=5))
        with self.assertRaises(ValueError): summarize([],target_bytes=100,small_bytes=200)
    def test_duplicate_group(self):
        with self.assertRaises(ValueError): report(group(),group())
    def test_identifier(self):
        self.assertEqual(validate_table('local.lakedoctor.transactions'),'local.lakedoctor.transactions')
        with self.assertRaises(ValueError): validate_table('local.x; DROP TABLE y')
    def test_null_partition(self):
        r=report(group(partition=None),group(partition='{"event_day":null}')); self.assertEqual(r['totals']['scope_count'],2)
