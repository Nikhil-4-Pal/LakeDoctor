"""Pure range algebra for integer and date-ordinal domains."""
from dataclasses import dataclass
from datetime import date

@dataclass(frozen=True)
class Interval:
    lower: int | None = None
    upper: int | None = None

    def intersect(self, other: 'Interval') -> 'Interval':
        lows = [x for x in (self.lower, other.lower) if x is not None]
        highs = [x for x in (self.upper, other.upper) if x is not None]
        return Interval(max(lows) if lows else None, min(highs) if highs else None)

    @property
    def empty(self):
        return self.lower is not None and self.upper is not None and self.lower > self.upper

    def as_dict(self, kind):
        def encode(value):
            return date.fromordinal(value).isoformat() if value is not None and kind == 'date' else value
        if self.empty:
            return {'type': kind, 'empty': True}
        return {'type': kind, 'lower': encode(self.lower), 'upper': encode(self.upper)}


def constraint(op, value):
    if op == 'eq': return Interval(value, value)
    if op == 'gt': return Interval(value + 1, None)
    if op == 'gte': return Interval(value, None)
    if op == 'lt': return Interval(None, value - 1)
    if op == 'lte': return Interval(None, value)
    raise ValueError('unsupported comparison')
