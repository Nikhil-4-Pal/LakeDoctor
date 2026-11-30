"""Multiple-choice knapsack for independent scopes and additive benefits.
All monetary values are integer micro-USD (or consistent integer units).
Skip is implicit; at most one action per scope. No automatic execution.
"""
from dataclasses import dataclass
from fractions import Fraction
from itertools import product


def integer(value, name):
    if type(value) is not int:
        raise ValueError(f'{name} must be an integer')


@dataclass(frozen=True, order=True)
class Candidate:
    scope: str
    action: str
    cost: int
    net: int

    def __post_init__(self):
        if not isinstance(self.scope, str) or not self.scope or not isinstance(self.action, str) or not self.action or self.action == 'skip':
            raise ValueError('Nonempty scope and non-skip action required')
        integer(self.cost, 'cost')
        integer(self.net, 'net')
        if self.cost < 0:
            raise ValueError('Negative budget cost')


@dataclass(frozen=True)
class Plan:
    selected: tuple[Candidate, ...] = ()

    @property
    def cost(self):
        return sum(c.cost for c in self.selected)

    @property
    def net(self):
        return sum(c.net for c in self.selected)


def groups(candidates, budget):
    integer(budget, 'budget')
    if budget < 0:
        raise ValueError('Negative budget')
    seen = set()
    result = {}
    for c in candidates:
        if not isinstance(c, Candidate):
            raise ValueError('Expected Candidate')
        key = (c.scope, c.action)
        if key in seen:
            raise ValueError(f'Duplicate candidate {key}')
        seen.add(key)
        if c.net > 0 and c.cost <= budget:
            result.setdefault(c.scope, []).append(c)
    return [sorted(result[s]) for s in sorted(result)]


def density(c):
    # Zero-cost positive actions rank first. Exact rational ratios avoid float ties.
    return (c.cost != 0, -Fraction(c.net, max(1, c.cost)), -c.net, c.cost, c.scope, c.action)


def greedy(candidates, budget, *, preselect=False):
    options = groups(candidates, budget)
    if preselect:
        options = [[min(g, key=lambda c: (-c.net, c.cost, c.action))] for g in options]
    selected, used, remaining = [], set(), budget
    for c in sorted((c for g in options for c in g), key=density):
        if c.scope not in used and c.cost <= remaining:
            selected.append(c)
            used.add(c.scope)
            remaining -= c.cost
    return Plan(tuple(sorted(selected)))


def exact(candidates, budget, *, max_states=200_000):
    """Sparse DP with Pareto pruning. Raises instead of silently approximating."""
    integer(max_states, 'max_states')
    if max_states < 1:
        raise ValueError('max_states must be positive')
    options = groups(candidates, budget)
    frontier = {0: (0, ())}
    for group in options:
        next_states = dict(frontier)  # skip this scope
        for cost, (net, chosen) in frontier.items():
            for c in group:
                new_cost = cost + c.cost
                if new_cost > budget:
                    continue
                value = (net + c.net, chosen + (c,))
                previous = next_states.get(new_cost)
                if previous is None or value[0] > previous[0] or (value[0] == previous[0] and value[1] < previous[1]):
                    next_states[new_cost] = value
                    if len(next_states) > max_states:
                        raise RuntimeError('Exact solver state limit exceeded; no optimality claim')
        frontier = {}
        best_net = -1
        for cost, value in sorted(next_states.items()):
            if value[0] > best_net:
                frontier[cost] = value
                best_net = value[0]
    cost, (_, selected) = min(frontier.items(), key=lambda x: (-x[1][0], x[0], x[1][1]))
    return Plan(selected)


def brute_force(candidates, budget, *, max_combinations=200_000):
    """Independent exhaustive reference for small fixtures only."""
    # Do not use the DP's positive-net or affordability filtering.
    integer(budget, 'budget')
    if budget < 0:
        raise ValueError('Negative budget')
    by_scope = {}
    for c in candidates:
        if not isinstance(c, Candidate):
            raise ValueError('Expected Candidate')
        if any(x.action == c.action for x in by_scope.get(c.scope, [])):
            raise ValueError('Duplicate candidate')
        by_scope.setdefault(c.scope, []).append(c)
    choices = [[None, *sorted(by_scope[s])] for s in sorted(by_scope)]
    size = 1
    for g in choices:
        size *= len(g)
    if size > max_combinations:
        raise RuntimeError('Reference search too large')
    best = Plan()
    for combo in product(*choices):
        p = Plan(tuple(c for c in combo if c is not None))
        if p.cost <= budget and (-p.net, p.cost, p.selected) < (-best.net, best.cost, best.selected):
            best = p
    return best
