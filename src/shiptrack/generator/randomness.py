"""Seeded random streams.

Each stream is named, so generating one day or shard never shifts another.
"""

from collections.abc import Sequence
from itertools import accumulate
from random import Random
from typing import TypeVar

T = TypeVar("T")


def stream(seed: int, *name: object) -> Random:
    return Random("/".join(map(str, (seed, *name))))


def cumulative(weights: Sequence[float]) -> tuple[float, ...]:
    return tuple(accumulate(weights))


def pick(rng: Random, options: Sequence[T], cumulative_weights: Sequence[float]) -> T:
    return rng.choices(options, cum_weights=cumulative_weights)[0]


def skewed(rng: Random, low: int, high: int) -> int:
    """Return an integer that is usually near ``low`` and sometimes near ``high``."""
    draw = rng.random()
    return low + int(draw * draw * (high - low))
