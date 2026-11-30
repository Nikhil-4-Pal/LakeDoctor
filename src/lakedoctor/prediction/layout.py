"""Predict candidate full-file bytes for hypothetical sorted integer-key layouts.

Not a physical-I/O or billing estimator. Assumes one global sort group and
roughly equal output file bytes; null keys and missing bounds are unsupported
for forecasting, while observed pruning retains files with missing bounds.
"""
from dataclasses import dataclass
from typing import Iterable, Sequence


@dataclass(frozen=True)
class FileRange:
    size_bytes: int
    lo: int | None
    hi: int | None

    def __post_init__(self):
        if self.size_bytes <= 0:
            raise ValueError("File size must be positive")
        if self.lo is not None and self.hi is not None and self.lo > self.hi:
            raise ValueError("Reversed file bounds")


def candidate_bytes(files: Iterable[FileRange], lo: int, hi: int) -> int:
    if lo > hi:
        raise ValueError("Reversed predicate bounds")
    return sum(f.size_bytes for f in files if f.lo is None or f.hi is None
               or (f.lo <= hi and f.hi >= lo))


def predict_sorted(files: Sequence[FileRange], target_bytes: int,
                   sample: Sequence[int] | None = None,
                   *, min_sample_per_file: int = 20) -> list[FileRange]:
    """Use uniform domain or empirical quantile boundaries, before rewriting.

    Adjacent virtual ranges share their boundary; this conservatively handles
    duplicate keys and quantile ties. The sample is not a formal confidence
    interval. Sample-assisted estimates require sufficient sample coverage.
    """
    if not files or target_bytes <= 0 or min_sample_per_file <= 0:
        raise ValueError("Positive target and nonempty layout required")
    if any(f.lo is None or f.hi is None for f in files):
        raise ValueError("Insufficient metadata: missing bounds")
    low = min(f.lo for f in files)
    high = max(f.hi for f in files)
    total = sum(f.size_bytes for f in files)
    n = (total + target_bytes - 1) // target_bytes
    if n > 100_000:
        raise ValueError("Virtual layout exceeds supported file count")
    if sample is None:
        edges = [low + (high - low) * i // n for i in range(n + 1)]
    else:
        values = sorted(sample)
        if len(values) < n * min_sample_per_file:
            raise ValueError("Insufficient sample for predicted file count")
        if values[0] < low or values[-1] > high:
            raise ValueError("Sample outside metadata domain")
        edges = [low] + [values[i * len(values) // n] for i in range(1, n)] + [high]
    q, r = divmod(total, n)
    return [FileRange(q + (i < r), edges[i], edges[i+1]) for i in range(n)]
