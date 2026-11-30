import unittest
import tempfile
from pathlib import Path
from datetime import datetime, timedelta, timezone
from copy import deepcopy
from lakedoctor.workload.profiling import profile, js_divergence

TABLE='local.db.t'
REPORT={'schema_version':1,'dialect':'spark','status_counts':{'supported':2,'unfiltered':1,'unsupported':1,'empty':1},'observations':[
    {'query_id':'a','status':'supported','table':TABLE,'constraints':{'id':{'type':'integer','lower':1,'upper':1}}},
    {'query_id':'b','status':'supported','table':TABLE,'constraints':{'id':{'type':'integer','lower':2,'upper':2}}},
    {'query_id':'f','status':'unfiltered','table':TABLE,'constraints':{}},
    {'query_id':'u','status':'unsupported','table':None,'constraints':{}},
    {'query_id':'e','status':'empty','table':TABLE,'constraints':{'id':{'type':'integer','empty':True}}}]}
AS_OF='2026-12-01T00:00:00+00:00'

def schedule(baseline,recent):
    return [{'event_id':f'{i}-{j}','query_id':q,'observed_at':f'2026-11-{day}T00:00:00+00:00'}
            for i,(day,qs) in enumerate([('20',baseline),('28',recent)]) for j,q in enumerate(qs)]

def run(events,report=REPORT,**kw):
    return profile(report,events,table=TABLE,as_of=AS_OF,min_usable=1,**kw)

class ProfileTests(unittest.TestCase):
    def test_divergence(self):
        self.assertEqual(js_divergence({'a':3},{'a':1}),0)
        self.assertEqual(js_divergence({'a':1},{'b':1}),1)
        self.assertIsNone(js_divergence({}, {'b':1}))
        self.assertAlmostEqual(js_divergence({'a':1,'b':1},{'a':1}),.31127812445913283)
    def test_stable(self):
        p=run(schedule('aabf','aabf')); self.assertEqual(p['profile_gate'],'eligible_for_review'); self.assertFalse(p['execution_evidence']); self.assertEqual(p['js_divergence_bits'],0)
    def test_drift(self):
        p=run(schedule('aaaa','bbbb')); self.assertEqual(p['profile_gate'],'abstain'); self.assertIn('distribution_shift',p['gate_reasons'])
    def test_decay(self):
        events=schedule('a','ab'); events[1]['observed_at']='2026-11-25T00:00:00Z'
        p=run(events,half_life_days=3); weights={s['signature']['constraints']['id']['lower']:s['decayed_count'] for s in p['recent']['signatures']}; self.assertAlmostEqual(weights[1],.25); self.assertAlmostEqual(weights[2],.5)
    def test_unsupported_and_empty(self):
        p=run(schedule('aeu','aeu')); self.assertEqual(p['recent']['usable_count'],1); self.assertAlmostEqual(p['recent']['coverage'],2/3); self.assertIn('recent_low_coverage',p['gate_reasons'])
    def test_no_evidence(self):
        p=run(schedule('','')); self.assertIsNone(p['js_divergence_bits']); self.assertEqual(p['profile_gate'],'abstain')
    def test_duplicate_and_unknown(self):
        e=schedule('a','b'); e[1]['event_id']=e[0]['event_id'];
        with self.assertRaises(ValueError): run(e)
        e=schedule('a','x');
        with self.assertRaises(ValueError): run(e)
    def test_time_boundaries(self):
        e=schedule('a','b'); e[0]['observed_at']='2026-11-24T00:00:00Z'; p=run(e); self.assertEqual(p['baseline']['event_count'],0); self.assertEqual(p['recent']['event_count'],2)
        for t in ('2026-12-01T00:00:00Z','2026-11-20T00:00:00'):
            e[0]['observed_at']=t
            with self.assertRaises(ValueError): run(e)
    def test_other_table(self):
        r=deepcopy(REPORT); r['observations'][1]['table']='other'; p=run(schedule('ab','ab'),report=r); self.assertEqual(p['recent']['usable_count'],1); self.assertEqual(p['recent']['status_counts']['other_table'],1)
    def test_invalid_report(self):
        r=deepcopy(REPORT); r['observations'][0]['constraints']['id']['upper']=0
        with self.assertRaises(ValueError): run(schedule('a','a'),report=r)
    def test_order_invariance(self):
        e=schedule('aab','ab'); self.assertEqual(run(e),run(list(reversed(e))))

class ProfileDatabaseTests(unittest.TestCase):
    def test_idempotency_and_source_isolation(self):
        try: import duckdb
        except ImportError: self.skipTest('DuckDB unavailable')
        from lakedoctor.persistence.workload_store import store_profile
        with tempfile.TemporaryDirectory() as tmp:
            db=Path(tmp)/'test.duckdb'; p=run(schedule('a','a'))
            a=store_profile(db,'one',p); b=store_profile(db,'one',p); c=store_profile(db,'two',p)
            self.assertEqual((a['status'],b['status'],c['status']),('inserted','unchanged','inserted')); self.assertEqual(a['profile_id'],b['profile_id']); self.assertNotEqual(a['profile_id'],c['profile_id'])
            con=duckdb.connect(str(db),read_only=True)
            try:
                self.assertEqual(con.execute('SELECT COUNT(*) FROM workload_profiles').fetchone()[0],2)
                self.assertEqual(con.execute('SELECT COUNT(*) FROM inspections').fetchone()[0],0)
            finally: con.close()
