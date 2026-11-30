import unittest
from decimal import Decimal as D
from lakedoctor.economics.cost_model import Tariff,billed_bytes,query_cost,maintenance_cost,storage_delta,evaluate

T=Tariff(D('5'),2**40,2**20,10*2**20,D('.44'),60,D('.0004'),D('.005'),D('.023'),2**30)

class CostTests(unittest.TestCase):
    def test_minimum_and_rounding(self):
        self.assertEqual(billed_bytes(0,T),10*2**20)
        self.assertEqual(billed_bytes(10*2**20+1,T),11*2**20)
    def test_minimum_can_eliminate_savings(self):
        self.assertEqual(query_cost(8*2**20,0,T),query_cost(1*2**20,0,T))
    def test_billing_is_per_query(self):
        self.assertGreater(2*query_cost(1,0,T),query_cost(2,0,T))
    def test_signed_regression(self):
        r=evaluate(before_scan_bytes=20*2**20,after_scan_bytes=30*2**20,before_gets=0,after_gets=0,queries=3,maintenance_usd=0,storage_delta_usd=0,tariff=T)
        self.assertLess(r['net_benefit_usd'],0)
        self.assertIsNone(r['break_even_queries_at_fixed_horizon'])
    def test_compute_minimum(self):
        r=maintenance_cost(seconds='0.3',dpus=2,get_requests=0,put_requests=0,validation_usd=0,other_usd=0,tariff=T)
        self.assertEqual(r['charged_seconds'],60)
        self.assertEqual(r['compute_usd'],D(60)*2*D('.44')/3600)
    def test_storage_overlap(self):
        self.assertEqual(storage_delta(old_bytes=2**30,new_bytes=2**30,horizon_days=30,retention_days=30,tariff=T),D('.023'))
        self.assertEqual(storage_delta(old_bytes=2**30,new_bytes=0,horizon_days=30,retention_days=0,tariff=T),-D('.023'))
    def test_fixed_horizon_break_even(self):
        r=evaluate(before_scan_bytes=2**40,after_scan_bytes=0,before_gets=0,after_gets=0,queries=3,maintenance_usd=10,storage_delta_usd=0,tariff=T)
        self.assertEqual(r['break_even_queries_at_fixed_horizon'],3)
        self.assertGreater(r['net_benefit_usd'],0)
    def test_invalid_inputs(self):
        with self.assertRaises(ValueError): billed_bytes(-1,T)
        with self.assertRaises(ValueError): maintenance_cost(seconds=-1,dpus=2,get_requests=0,put_requests=0,validation_usd=0,other_usd=0,tariff=T)

if __name__=='__main__': unittest.main()
