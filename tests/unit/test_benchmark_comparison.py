import unittest
from lakedoctor.benchmarking.comparison import (DAYS, IDS, File, counts, group, ranges, vector, predict, choose, evaluate, oracle, transition, summarize)
from lakedoctor.benchmarking.fixture import specification, workload
from lakedoctor.prediction.layout import FileRange

class ComparisonTests(unittest.TestCase):
    def setUp(self):
        self.files=tuple(File(f'{d}-{i}',d,100,10,1,10000) for d in DAYS for i in range(2))
        self.original={d:ranges(fs) for d,fs in group(self.files).items()}
        self.alt={d:[FileRange(100,1,200),FileRange(100,201,10000)] for d in DAYS}
        self.c=dict.fromkeys(IDS,0); self.c['q01']=10; self.c['q08']=5; self.c['q09']=1
    def test_vectors(self):
        self.assertEqual(vector(self.original),(200,)*8+(1600,1600))
        r=evaluate(self.original,self.alt,[DAYS[0]],self.c,200)
        self.assertEqual(r['avoided_candidate_bytes'],1100)
        self.assertEqual(r['after_query_bytes']['q10'],1600)
    def test_budget(self):
        self.assertEqual(choose(self.original,self.alt,self.c,200),[DAYS[0]])
        self.assertEqual(choose(self.original,self.alt,self.c,199),[])
        with self.assertRaises(ValueError): evaluate(self.original,self.alt,[DAYS[0],DAYS[1]],self.c,200)
    def test_exact_vs_oracle(self):
        for budget in (0,199,200,400,600,1600):
            r=evaluate(self.original,self.alt,choose(self.original,self.alt,self.c,budget),self.c,budget)
            self.assertEqual(r['avoided_candidate_bytes'],oracle(self.original,self.alt,self.c,budget)['avoided_candidate_bytes'])
    def test_negative_gain(self):
        alt={d:[FileRange(300,1,10000)] for d in DAYS}
        self.assertEqual(choose(self.original,alt,self.c,1600),[])
        self.assertLess(evaluate(self.original,alt,[DAYS[0]],self.c,200)['avoided_candidate_bytes'],0)
    def test_no_maintenance(self):
        r=evaluate(self.original,self.alt,[],self.c,0)
        self.assertEqual(r['before_workload_bytes'],r['after_workload_bytes'])
        self.assertEqual(r['avoided_candidate_bytes'],0)
    def test_duplicate_selection(self):
        with self.assertRaises(ValueError): evaluate(self.original,self.alt,[DAYS[0],DAYS[0]],self.c,400)
    def test_metadata_validation(self):
        with self.assertRaises(ValueError): File('x',DAYS[0],100,10,100,1)
        with self.assertRaises(ValueError): group(self.files+(self.files[0],))
        with self.assertRaises(ValueError): group(self.files[2:])
    def test_counts(self):
        _,_,training,held=workload(specification()); events=training['scenarios']['training']['events']
        c=counts(events); self.assertEqual(sum(c.values()),240); self.assertEqual(c['q01'],160)
        self.assertEqual(sum(counts(held['scenarios']['stable']['events']).values()),120)
        with self.assertRaises(ValueError): counts(events+[events[0]])
        with self.assertRaises(ValueError): counts([{'event_id':'x','query_id':'unknown'}])
    def test_predict(self):
        p=predict(self.original,100); self.assertEqual(set(p),set(DAYS))
        for d in DAYS: self.assertEqual(sum(x.size_bytes for x in p[d]),200)
    def test_transition(self):
        d=DAYS[0]; new=tuple(f for f in self.files if f.day!=d)+(File('new',d,180,20,1,10000),)
        m=[dict(failed_data_files_count=0,rewritten_data_files_count=2,rewritten_bytes_count=200,added_data_files_count=1)]
        self.assertTrue(all(transition(self.files,new,d,m).values()))
        wrong=tuple(File('changed',f.day,f.size,f.records,f.lo,f.hi) if f==self.files[2] else f for f in new)
        self.assertFalse(transition(self.files,wrong,d,m)['outside_scope_unchanged'])
        self.assertFalse(transition(self.files,new,d,[dict(m[0],failed_data_files_count=1)])['rewrite_metrics'])
    def test_summary(self):
        self.assertEqual(summarize(self.files,101)[DAYS[0]],dict(files=2,bytes=200,records=20,small_files=2,candidate_bytes_100_200=200))
