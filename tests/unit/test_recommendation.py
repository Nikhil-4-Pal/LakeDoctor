import unittest
from dataclasses import replace
from lakedoctor.advisor.recommendation import Action, solve, recommend
from lakedoctor.advisor.estimation import estimate
from test_advisory_estimation import fixture
from lakedoctor.economics.cost_model import Tariff

T=Tariff('0.000001',1,1,10,'0',0,'0','0','0',1)
class RecommendationTests(unittest.TestCase):
    def test_nonadditive_minimum(self):
        r=solve((12,),(1,),[Action('a','sort',1,(-2,)),Action('b','sort',1,(-2,))],T,2)
        self.assertEqual(r['net_micro_usd'],1); self.assertEqual(len(r['selected']),1)
        self.assertEqual(r['additive_baseline']['sum_individual_net_micro_usd'],2)
        self.assertEqual(r['additive_baseline']['net_micro_usd'],0)
    def test_joint_profitability(self):
        t=replace(T,rounding_bytes=10)
        r=solve((20,),(1,),[Action('a','sort',2,(-4,)),Action('b','sort',2,(-7,))],t,4)
        self.assertEqual(r['net_micro_usd'],6); self.assertEqual(len(r['selected']),2)
        self.assertEqual(r['additive_baseline']['selected'],[])
    def test_alternatives_mutually_exclusive(self):
        r=solve((30,),(1,),[Action('a','sort',1,(-15,)),Action('a','binpack',1,(-10,))],T,2)
        self.assertEqual([a['action'] for a in r['selected']],['sort'])
    def test_budget(self):
        r=solve((30,),(1,),[Action('a','sort',3,(-15,))],T,2)
        self.assertEqual(r['status'],'skip')
    def test_negative_and_zero(self):
        r=solve((10,),(1,),[Action('a','sort',0,(0,)),Action('b','sort',1,(5,))],T,2)
        self.assertEqual(r['selected'],[])
    def test_signed_regression(self):
        r=solve((30,30),(1,2),[Action('a','sort',1,(-10,5))],T,2)
        self.assertEqual(r['individual_candidates'][0]['net_micro_usd'],-1)
    def test_zero_cost_positive(self):
        r=solve((30,),(1,),[Action('a','sort',0,(-10,))],T,0)
        self.assertEqual(r['net_micro_usd'],10)
    def test_limit(self):
        r=solve((30,),(1,),[Action('a','sort',1,(-5,)),Action('b','sort',1,(-5,))],T,2,max_combinations=3)
        self.assertEqual(r['status'],'abstain'); self.assertFalse(r['optimality_proven'])
    def test_duplicate(self):
        a=Action('a','sort',1,(-2,))
        with self.assertRaises(ValueError): solve((30,),(1,),[a,a],T,2)
    def test_invalid_vector(self):
        with self.assertRaises(ValueError): solve((30,),(1,),[Action('a','sort',1,(-31,))],T,2)
    def test_overlapping_deltas(self):
        with self.assertRaises(ValueError): solve((10,),(1,),[Action('a','sort',1,(-8,)),Action('b','sort',1,(-8,))],T,2)
    def test_deterministic_tie(self):
        actions=[Action('b','sort',1,(-10,)),Action('a','sort',1,(-10,))]
        self.assertEqual(solve((30,),(1,),actions,T,1),solve((30,),(1,),list(reversed(actions)),T,1))
        self.assertEqual(solve((30,),(1,),actions,T,1)['selected'][0]['partition'],'a')

class IntegrationTests(unittest.TestCase):
    def test_reproduce_and_scale(self):
        args=fixture(); e=estimate(*args,target_bytes=100)
        r=recommend(*args,e,budget_micro_usd=2000000,query_multiplier=2)
        self.assertEqual(r['status'],'positive_scenario')
        self.assertEqual(r['net_micro_usd'],2000000)
        self.assertFalse(r['execution_authorized'])
    def test_tampered_estimate(self):
        args=fixture(); e=estimate(*args); e['candidates'][0]['net_benefit_usd']='999'
        with self.assertRaises(ValueError): recommend(*args,e,budget_micro_usd=2000000)
    def test_workload_gate(self):
        r,l,p,c=fixture(); p['config']['min_usable']=2
        p['gate_reasons']=['baseline_insufficient_usable_events','recent_insufficient_usable_events']; p['profile_gate']='abstain'
        e=estimate(r,l,p,c)
        plan=recommend(r,l,p,c,e,budget_micro_usd=2000000)
        self.assertEqual(plan['reason'],'workload_gate'); self.assertEqual(plan['selected'],[])
    def test_nonzero_request_assumption(self):
        r,l,p,c=fixture(); c['assumptions']['query_gets_before']=1
        e=estimate(r,l,p,c)
        with self.assertRaises(ValueError): recommend(r,l,p,c,e,budget_micro_usd=2000000)

if __name__=='__main__': unittest.main()
