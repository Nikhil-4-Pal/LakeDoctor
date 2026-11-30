import copy
import unittest
from tempfile import TemporaryDirectory
from pathlib import Path
from lakedoctor.persistence.metadata_store import COUNTERS, validate_report, ingest_reports, list_inspections, compare_inspections


def fixture(snapshot='7564296427297794573', files=2):
    counters = dict.fromkeys(COUNTERS, 0)
    counters.update(data_files=files, data_bytes=100, physical_data_records=10, small_files=files, small_file_bytes=100)
    return dict(schema_version=1, mode='read_only_metadata', table='local.test.events', snapshot_id=snapshot,
                thresholds=dict(target_file_bytes=1024, small_file_bytes=128),
                totals=dict(counters, scope_count=1, fragmented_scope_count=int(files>1)),
                scopes=[dict(counters, spec_id=0, partition={'day': '2026-01-01'}, fragmentation_signal=files>1, unsupported_content=False)])

class ValidationTests(unittest.TestCase):
    def test_large_id_preserved(self):
        self.assertEqual(validate_report(fixture())['snapshot_id'], '7564296427297794573')
    def test_invalid_snapshot(self):
        r = fixture(); r['snapshot_id'] = 1.5
        with self.assertRaises(ValueError): validate_report(r)
    def test_inconsistent_totals(self):
        r = fixture(); r['totals']['data_bytes'] += 1
        with self.assertRaises(ValueError): validate_report(r)
    def test_duplicate_scope(self):
        r = fixture(); r['scopes'].append(copy.deepcopy(r['scopes'][0]))
        with self.assertRaises(ValueError): validate_report(r)
    def test_invalid_counter(self):
        r = fixture(); r['scopes'][0]['data_files'] = -1
        with self.assertRaises(ValueError): validate_report(r)
    def test_schema_version(self):
        r = fixture(); r['schema_version'] = 2
        with self.assertRaises(ValueError): validate_report(r)

class DatabaseTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.db = Path(self.tmp.name)/'test.duckdb'
    def test_reopen_and_compare(self):
        a,b = ingest_reports(self.db,'warehouse-a',[fixture(),fixture('123',1)])
        self.assertEqual(len(list_inspections(self.db)),2)
        result = compare_inspections(self.db,a['inspection_id'],b['inspection_id'])
        self.assertEqual(result['delta_after_minus_before']['data_files'],-1)
    def test_idempotent(self):
        a = ingest_reports(self.db,'warehouse-a',[fixture()])[0]
        b = ingest_reports(self.db,'warehouse-a',[fixture()])[0]
        self.assertEqual(a['inspection_id'],b['inspection_id'])
        self.assertEqual(b['status'],'unchanged')
        self.assertEqual(len(list_inspections(self.db)),1)
        import duckdb
        with duckdb.connect(str(self.db),read_only=True) as con:
            self.assertEqual(con.execute('SELECT count(*) FROM inspection_scopes').fetchone()[0],1)
    def test_conflict_rolls_back_batch(self):
        ingest_reports(self.db,'warehouse-a',[fixture()])
        with self.assertRaises(ValueError):
            ingest_reports(self.db,'warehouse-a',[fixture('123'),fixture(files=1)])
        self.assertEqual(len(list_inspections(self.db)),1)
    def test_distinct_sources(self):
        a = ingest_reports(self.db,'warehouse-a',[fixture()])[0]
        b = ingest_reports(self.db,'warehouse-b',[fixture()])[0]
        self.assertNotEqual(a['inspection_id'],b['inspection_id'])
        with self.assertRaises(ValueError): compare_inspections(self.db,a['inspection_id'],b['inspection_id'])
    def test_threshold_changes(self):
        a = ingest_reports(self.db,'warehouse-a',[fixture()])[0]
        r = fixture(); r['thresholds']['target_file_bytes']=2048
        b = ingest_reports(self.db,'warehouse-a',[r])[0]
        self.assertNotEqual(a['inspection_id'],b['inspection_id'])
        with self.assertRaises(ValueError): compare_inspections(self.db,a['inspection_id'],b['inspection_id'])
