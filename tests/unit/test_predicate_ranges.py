import unittest
from lakedoctor.workload.predicate_ranges import Interval, constraint

class RangeTests(unittest.TestCase):
    def test_intersection(self):
        self.assertEqual(Interval(100,None).intersect(Interval(None,199)), Interval(100,199))
    def test_contradiction(self):
        self.assertTrue(Interval(10,5).empty)
    def test_strict_integer(self):
        self.assertEqual(constraint('gt',4),Interval(5,None))
        self.assertEqual(constraint('lt',4),Interval(None,3))
    def test_date_serialization(self):
        self.assertEqual(Interval(1,2).as_dict('date'), {'type':'date','lower':'0001-01-01','upper':'0001-01-02'})
