import unittest
from lakedoctor.benchmarking.fixture import specification
from lakedoctor.benchmarking.comparison import DAYS, IDS
from lakedoctor.benchmarking.sensitivity import prediction_errors, sweep, validate_counts, MIB, BUDGETS
from lakedoctor.prediction.layout import FileRange

class SensitivityTests(unittest.TestCase):
    def setUp(self):
        self.spec=specification()
        self.orig={d:[FileRange(100,1,10000),FileRange(100,1,10000)] for d in DAYS}
        self.pred={d:[FileRange(100,1,200),FileRange(100,201,10000)] for d in DAYS}
        self.meas={d:list(fs) for d,fs in self.pred.items()}
        self.scopes=[dict(partition=d,input_bytes=200,files=2,small_files=2,idealized_files=1,touching_queries=1) for d in DAYS]
        self.counts={q:1 for q in IDS}; self.counts['q01']=10
    def run_sweep(self,budgets=(0,200,400,1600),heldout=None):
        return sweep(self.orig,self.pred,self.meas,self.scopes,self.counts,heldout or self.counts,budgets)
    def test_probe_count(self):
        r=prediction_errors(self.orig,self.pred,self.meas,self.spec)
        self.assertEqual(len(r['probes']),64); self.assertEqual(r['summary']['skewed']['probes'],32)
    def test_perfect_prediction(self):
        r=prediction_errors(self.orig,self.pred,self.meas,self.spec)
        self.assertEqual(r['summary']['all']['uniform_normalized_mae'],0)
        self.assertGreater(r['summary']['all']['no_change_normalized_mae'],0)
    def test_signed_error(self):
        r=prediction_errors(self.orig,self.orig,self.meas,self.spec)
        row=next(x for x in r['probes'] if x['lower']==100 and x['upper']==200)
        self.assertEqual(row['signed_error_bytes'],100)
    def test_outside_domain(self):
        r=prediction_errors(self.orig,self.pred,self.meas,self.spec)
        self.assertTrue(all(x['observed_bytes']==x['predicted_bytes']==0 for x in r['probes'] if x['lower']==10001))
    def test_zero_budget(self):
        self.assertTrue(all(o['selected']==[] for o in self.run_sweep()[0]['outcomes'].values()))
    def test_budget_constraints(self):
        for row in self.run_sweep():
            self.assertTrue(all(o['input_bytes']<=row['budget_input_bytes'] for o in row['outcomes'].values()))
    def test_exact_matches_oracle_when_predictions_correct(self):
        for row in self.run_sweep():
            self.assertEqual(row['outcomes']['lakedoctor_uniform']['regret_candidate_bytes'],0)
    def test_no_heldout_leakage(self):
        shifted=dict(self.counts,q01=1,q08=100)
        a,b=self.run_sweep(),self.run_sweep(heldout=shifted)
        self.assertEqual([x['policies'] for x in a],[x['policies'] for x in b])
        self.assertNotEqual(a[1]['outcomes']['hindsight_oracle']['selected'],b[1]['outcomes']['hindsight_oracle']['selected'])
    def test_invalid_counts(self):
        for c in ({},dict(self.counts,q01=-1),dict(self.counts,q01=True),{q:0 for q in IDS}):
            with self.assertRaises(ValueError): validate_counts(c)
    def test_invalid_budget_grid(self):
        for grid in ((200,0),(0,0),(-1,),(),(True,)):
            with self.assertRaises(ValueError): self.run_sweep(grid)
    def test_full_budget(self):
        row=self.run_sweep()[-1]
        self.assertEqual(len(row['outcomes']['lakedoctor_uniform']['selected']),8)
        self.assertEqual(row['outcomes']['lakedoctor_uniform']['input_bytes'],1600)
    def test_default_grid_anchor(self):
        self.assertIn(15*MIB,BUDGETS); self.assertEqual(BUDGETS[-1],54*MIB)
