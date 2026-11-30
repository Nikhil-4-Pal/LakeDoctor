import unittest
from dataclasses import replace
from lakedoctor.execution.sandbox import File,State,Rejected,make_plan,authorize,digest,rewrite_sql,validate_transition

class SandboxTests(unittest.TestCase):
    def setUp(self):
        self.run='abcdef123456'; self.before=State('123',(File('a',1,10,5,1,100),File('b',1,20,5,1,200),File('c',2,30,10,1,300)))
        self.plan=make_plan(self.before,self.run,1,'binpack'); self.hash=digest(self.plan)
        self.after=State('456',(File('d',1,28,10,1,200),self.before.files[2]))
        self.metrics=[dict(failed_data_files_count=0,rewritten_data_files_count=2,rewritten_bytes_count=30,added_data_files_count=1)]
        self.logical=dict(schema_equal=True,before_count=20,after_count=20,removed_rows=0,added_rows=0)
    def auth(self,p=None,s=None,h=None,opt=True,run=None):
        authorize(self.plan if p is None else p,self.before if s is None else s,self.run if run is None else run,self.hash if h is None else h,sandbox_opt_in=opt)
    def test_valid(self): self.auth()
    def test_opt_in(self):
        with self.assertRaisesRegex(Rejected,'opt-in'): self.auth(opt=False)
    def test_advisory(self):
        with self.assertRaisesRegex(Rejected,'advisory'): self.auth(p={'kind':'maintenance_plan'})
    def test_tampered(self):
        with self.assertRaisesRegex(Rejected,'digest'): self.auth(p={**self.plan,'day':2})
    def test_stale(self):
        with self.assertRaisesRegex(Rejected,'stale'): self.auth(s=self.after)
    def test_layout_mismatch(self):
        with self.assertRaisesRegex(Rejected,'layout changed'): self.auth(s=State('123',(replace(self.before.files[0],size=11),*self.before.files[1:])))
    def test_run_binding(self):
        with self.assertRaises(Rejected): self.auth(run='abcdef123457')
    def test_forged_fields(self):
        p={**self.plan,'input_bytes':1}
        with self.assertRaises(Rejected): self.auth(p=p,h=digest(p))
    def test_unsupported_action(self):
        with self.assertRaises(Rejected): make_plan(self.before,self.run,1,'drop')
    def test_sql_allowlist(self):
        self.assertIn("where => 'event_day = 1'",rewrite_sql(self.plan))
        self.assertIn('customer_id ASC NULLS FIRST',rewrite_sql(make_plan(self.before,self.run,1,'sort')))
        with self.assertRaises(Rejected): rewrite_sql({**self.plan,'table':'other.table'})
    def test_valid_transition(self): self.assertTrue(all(validate_transition(self.before,self.after,self.plan,self.metrics,self.logical).values()))
    def test_scope_violation(self):
        s=State('456',(self.after.files[0],replace(self.after.files[1],path='changed')))
        self.assertFalse(validate_transition(self.before,s,self.plan,self.metrics,self.logical)['untouched_other_partition'])
    def test_logical_failure(self): self.assertFalse(validate_transition(self.before,self.after,self.plan,self.metrics,{**self.logical,'added_rows':1})['exact_equivalence'])
    def test_metrics_failure(self): self.assertFalse(validate_transition(self.before,self.after,self.plan,[{**self.metrics[0],'failed_data_files_count':1}],self.logical)['rewrite_metrics'])
    def test_duplicate_file(self):
        with self.assertRaises(Rejected): State('123',self.before.files+(self.before.files[0],))
