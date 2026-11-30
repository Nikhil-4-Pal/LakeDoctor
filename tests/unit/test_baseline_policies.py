import unittest
from lakedoctor.benchmarking.baselines import select


def scope(day, b, f, ideal, q, small=None):
    return dict(partition=day,input_bytes=b,files=f,idealized_files=ideal,touching_queries=q,small_files=f if small is None else small)

class BaselineTests(unittest.TestCase):
    def setUp(self): self.scopes=[scope('a',4,6,2,100),scope('b',8,8,4,3),scope('c',5,12,3,10)]
    def picked(self,policy,budget): return [x['partition'] for x in select(policy,self.scopes,budget)['selected']]
    def test_no_maintenance(self): self.assertEqual(self.picked('no_maintenance',100),[])
    def test_threshold(self): self.assertEqual(self.picked('threshold',9),['c','a'])
    def test_largest(self): self.assertEqual(self.picked('largest_first',9),['b'])
    def test_frequency(self): self.assertEqual(self.picked('frequency_first',9),['a','c'])
    def test_skip_oversized(self): self.assertEqual(self.picked('largest_first',5),['c'])
    def test_exact_budget(self): self.assertEqual(select('frequency_first',self.scopes,9)['input_bytes_remaining'],0)
    def test_zero_budget(self): self.assertEqual(self.picked('threshold',0),[])
    def test_threshold_small_fraction(self): self.assertEqual(select('threshold',[scope('a',5,8,2,10,3)],5)['selected'],[])
    def test_tie_break(self): self.assertEqual(select('frequency_first',[scope('b',4,2,1,5),scope('a',4,2,1,5)],4)['selected'][0]['partition'],'a')
    def test_invalid(self):
        for scopes,budget in [(self.scopes,-1),(self.scopes+[self.scopes[0]],9),([scope('a',0,2,1,1)],9)]:
            with self.assertRaises(ValueError): select('threshold',scopes,budget)
