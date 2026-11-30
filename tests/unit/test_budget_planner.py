import random
import unittest
from lakedoctor.planner.budget import Candidate as C, exact, greedy, brute_force


class BudgetPlannerTests(unittest.TestCase):
    def test_preselection_counterexample(self):
        cs = [C('A','sort',10,11), C('A','binpack',4,8), C('B','binpack',6,10)]
        self.assertEqual(exact(cs,10).net,18)
        self.assertEqual(greedy(cs,10,preselect=True).net,10)

    def test_density_counterexample(self):
        cs = [C('A','sort',6,12),C('B','sort',5,9),C('C','sort',5,9)]
        self.assertEqual(greedy(cs,10).net,12)
        self.assertEqual(exact(cs,10).net,18)

    def test_negative_and_zero_net(self):
        self.assertEqual(exact([C('A','sort',0,-1),C('B','sort',1,0)],10).selected,())

    def test_zero_cost(self):
        self.assertEqual(exact([C('A','sort',0,7),C('A','binpack',0,6)],0).net,7)

    def test_budget_and_exclusivity(self):
        p=exact([C('A','sort',3,9),C('A','binpack',2,7),C('B','sort',4,10)],6)
        self.assertEqual((p.cost,p.net),(6,17))
        self.assertEqual(len({c.scope for c in p.selected}),len(p.selected))

    def test_invalid(self):
        for args in [('A','sort',-1,2),('A','sort',True,2),('A','sort',1,1.2),('A','skip',1,2)]:
            with self.assertRaises(ValueError): C(*args)
        with self.assertRaises(ValueError): exact([], -1)
        with self.assertRaises(ValueError): exact([C('A','sort',1,2)]*2,10)

    def test_determinism_and_cost_tie(self):
        cs=[C('A','sort',2,10),C('A','binpack',1,10),C('B','sort',1,10)]
        self.assertEqual(exact(cs,1),exact(reversed(cs),1))
        self.assertEqual(exact(cs,2).cost,2)

    def test_empty(self):
        self.assertEqual(exact([],0).net,0)

    def test_state_guard(self):
        with self.assertRaises(RuntimeError): exact([C('A','sort',1,2)],1,max_states=1)

    def test_random_reference(self):
        rng=random.Random(20261130)
        for _ in range(200):
            cs=[C(str(g),str(a),rng.randrange(0,15),rng.randrange(-5,30)) for g in range(rng.randrange(1,7)) for a in range(rng.randrange(1,4))]
            budget=rng.randrange(0,30)
            p,q=exact(cs,budget),brute_force(cs,budget)
            self.assertEqual((p.net,p.cost),(q.net,q.cost))
            self.assertGreaterEqual(p.net,greedy(cs,budget).net)
            self.assertLessEqual(p.cost,budget)
