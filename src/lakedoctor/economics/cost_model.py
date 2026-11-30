"""Offline monetary model; inputs must be measured or explicitly assumed."""
from dataclasses import dataclass
from decimal import Decimal, ROUND_CEILING

D = Decimal


def money(x):
    value = D(str(x))
    if not value.is_finite() or value < 0:
        raise ValueError('Expected finite nonnegative input')
    return value


def count(x):
    if isinstance(x, bool) or not isinstance(x, int) or x < 0:
        raise ValueError('Expected nonnegative integer count')
    return x


@dataclass(frozen=True)
class Tariff:
    scan_usd_per_unit: Decimal
    scan_unit_bytes: int
    rounding_bytes: int
    minimum_bytes: int
    compute_usd_per_dpu_hour: Decimal
    compute_minimum_seconds: int
    get_usd_per_1000: Decimal
    put_usd_per_1000: Decimal
    storage_usd_per_unit_month: Decimal
    storage_unit_bytes: int
    month_days: int = 30

    def __post_init__(self):
        for k in ('scan_usd_per_unit', 'compute_usd_per_dpu_hour', 'get_usd_per_1000', 'put_usd_per_1000', 'storage_usd_per_unit_month'):
            object.__setattr__(self, k, money(getattr(self, k)))
        for k in ('scan_unit_bytes', 'rounding_bytes', 'minimum_bytes', 'compute_minimum_seconds', 'storage_unit_bytes', 'month_days'):
            count(getattr(self, k))
        if not all(getattr(self,k) > 0 for k in ('scan_unit_bytes','rounding_bytes','storage_unit_bytes','month_days')):
            raise ValueError('Unit sizes and month_days must be positive')


def billed_bytes(scan_bytes: int, tariff: Tariff) -> int:
    """For one successful, chargeable query, not a partition or query batch."""
    count(scan_bytes)
    r = tariff.rounding_bytes
    return max(tariff.minimum_bytes, ((scan_bytes + r - 1) // r) * r)


def query_cost(scan_bytes: int, get_requests: int, tariff: Tariff) -> Decimal:
    return (D(billed_bytes(scan_bytes, tariff)) / tariff.scan_unit_bytes * tariff.scan_usd_per_unit
            + D(count(get_requests)) / 1000 * tariff.get_usd_per_1000)


def maintenance_cost(*, seconds, dpus, get_requests, put_requests, validation_usd, other_usd, tariff):
    duration = money(seconds)
    capacity = money(dpus)
    if duration > 0 and capacity == 0:
        raise ValueError('Nonzero duration requires positive capacity')
    charged = max(D(tariff.compute_minimum_seconds), duration.to_integral_value(rounding=ROUND_CEILING)) if duration > 0 else D(0)
    compute = charged * capacity * tariff.compute_usd_per_dpu_hour / 3600
    requests = D(count(get_requests)) / 1000 * tariff.get_usd_per_1000 + D(count(put_requests)) / 1000 * tariff.put_usd_per_1000
    validation = money(validation_usd)
    other = money(other_usd)
    return {'charged_seconds': charged, 'compute_usd': compute, 'request_usd': requests, 'validation_usd': validation, 'other_usd': other, 'total_usd': compute + requests + validation + other}


def storage_delta(*, old_bytes, new_bytes, horizon_days, retention_days, tariff):
    """Relative to retaining old active layout; assumes one rewrite and no further writes."""
    old, new = count(old_bytes), count(new_bytes)
    horizon, retention = count(horizon_days), count(retention_days)
    overlap = min(horizon, retention)
    # During overlap both old and new files exist; afterward only new files exist.
    byte_days = new * overlap + (new - old) * (horizon - overlap)
    return D(byte_days) / tariff.storage_unit_bytes / tariff.month_days * tariff.storage_usd_per_unit_month


def evaluate(*, before_scan_bytes, after_scan_bytes, before_gets, after_gets, queries, maintenance_usd, storage_delta_usd, tariff):
    before = query_cost(before_scan_bytes, before_gets, tariff)
    after = query_cost(after_scan_bytes, after_gets, tariff)
    saving = before - after  # signed: regressions are costs, not zero
    n = count(queries)
    fixed = money(maintenance_usd) + D(str(storage_delta_usd))
    if not fixed.is_finite():
        raise ValueError('Nonfinite fixed cost')
    gross = saving * n
    net = gross - fixed
    # This is a fixed-horizon break-even query count, not a time forecast.
    breakeven = (max(0, int((fixed / saving).to_integral_value(rounding=ROUND_CEILING))) if saving > 0 else None)
    return {'before_billed_bytes_per_query': billed_bytes(before_scan_bytes, tariff), 'after_billed_bytes_per_query': billed_bytes(after_scan_bytes, tariff), 'before_usd_per_query': before, 'after_usd_per_query': after, 'signed_savings_per_query_usd': saving, 'gross_savings_usd': gross, 'incremental_storage_usd': D(str(storage_delta_usd)), 'fixed_horizon_cost_usd': fixed, 'net_benefit_usd': net, 'break_even_queries_at_fixed_horizon': breakeven, 'decision': 'positive_scenario' if net > 0 else 'skip'}
