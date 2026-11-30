from collections import Counter
from datetime import datetime
from itertools import product
import unittest
from lakedoctor.benchmarking.fixture import specification, batch_ranges, workload, digest, key_sql, payload_sql, HOT_COUNTS


class BenchmarkFixtureTests(unittest.TestCase):
    def test_full_factorial(self):
        spec=specification(); scopes=spec['scopes']
        self.assertEqual(len(scopes),8)
        self.assertEqual({(s['rows'],s['batches'],s['distribution']) for s in scopes},set(product((120000,240000),(4,12),('uniform','skewed'))))
        self.assertEqual(spec['total_rows'],1440000)

    def test_disjoint_ids(self):
        scopes=specification()['scopes']; last=0
        for s in scopes:
            self.assertEqual(s['start_id'],last); self.assertEqual(s['end_id']-last,s['rows']); last=s['end_id']
        self.assertEqual(last,1440000)

    def test_batches_cover_each_scope(self):
        spec=specification(); spans={s['event_date']:[] for s in spec['scopes']}
        for b in range(12):
            for s,lo,hi in batch_ranges(spec,b): spans[s['event_date']].append((lo,hi))
        for s in spec['scopes']:
            actual=spans[s['event_date']]; self.assertEqual(len(actual),s['batches']); last=s['start_id']
            for lo,hi in actual:
                self.assertEqual(lo,last); self.assertGreater(hi,lo); last=hi
            self.assertEqual(last,s['end_id'])
        with self.assertRaises(ValueError): batch_ranges(spec,12)

    def test_manifest_reproducible(self):
        self.assertEqual(digest(specification()),digest(specification()))
        self.assertEqual(digest(workload(specification())),digest(workload(specification())))

    def test_training_heldout_separation(self):
        _,queries,schedule,heldout=workload(specification()); anchor=datetime.fromisoformat(schedule['as_of'])
        train=schedule['scenarios']['training']['events']; self.assertEqual(len(train),240)
        ids={x['event_id'] for x in train}; self.assertEqual(len(ids),240)
        self.assertTrue(all(datetime.fromisoformat(x['observed_at'])<anchor for x in train))
        for s in heldout['scenarios'].values():
            ev=s['events']; self.assertEqual(len(ev),120)
            self.assertTrue(all(datetime.fromisoformat(x['observed_at'])>=anchor for x in ev))
            self.assertFalse(ids & {x['event_id'] for x in ev}); ids.update(x['event_id'] for x in ev)
            self.assertTrue({x['query_id'] for x in ev}<={q['query_id'] for q in queries})

    def test_stable_and_drift_counts(self):
        _,_,schedule,heldout=workload(specification()); train=schedule['scenarios']['training']['events']
        counts=lambda ev: Counter(x['query_id'] for x in ev)
        baseline=counts(train[:120]); self.assertEqual(baseline,counts(train[120:])); self.assertEqual(baseline,counts(heldout['scenarios']['stable']['events']))
        self.assertEqual([baseline[f'q{i+1:02}'] for i in range(8)],list(HOT_COUNTS))
        drift=counts(heldout['scenarios']['drift']['events']); self.assertEqual(drift['q01'],2); self.assertEqual(drift['q08'],80)
        self.assertEqual(drift['q09'],baseline['q09']); self.assertEqual(drift['q10'],baseline['q10'])

    def test_expression_guard(self):
        self.assertIn('xxhash64',key_sql('id','uniform')); self.assertIn('CASE WHEN',key_sql('transaction_id','skewed')); self.assertIn('sha2',payload_sql('id'))
        with self.assertRaises(ValueError): key_sql('id','unknown')
        with self.assertRaises(ValueError): payload_sql('arbitrary')
