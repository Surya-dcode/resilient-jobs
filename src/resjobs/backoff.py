"""Retry delay calculation."""

from __future__ import annotations

import random


def backoff_delay(
    attempt: int,
    base: float = 1.0,
    cap: float = 300.0,
    jitter: float = 0.5,
    rng: random.Random | None = None,
) -> float:
    """Return how many seconds to wait before the next try.

    ``attempt`` is the number of the attempt that just failed, starting at 1.
    The delay doubles with each attempt (``base``, ``2 * base``, ``4 * base``...)
    and never goes above ``cap``.

    ``jitter`` is the fraction of the delay that is random. With the default of
    0.5 the delay for attempt ``n`` falls in ``[d / 2, d]`` where ``d`` is the
    exponential value. Because ``d`` doubles each time, the range for attempt
    ``n + 1`` starts where the range for ``n`` ends, so delays never shrink from
    one attempt to the next until the cap is reached. The randomness spreads out
    retries from many jobs that failed at the same moment.
    """
    if attempt < 1:
        raise ValueError("attempt starts at 1")
    if base < 0 or cap < 0:
        raise ValueError("base and cap must not be negative")
    if not 0.0 <= jitter <= 1.0:
        raise ValueError("jitter must be between 0 and 1")

    # Cap the exponent too, so a very large attempt number cannot overflow.
    exponential = min(cap, base * (2 ** min(attempt - 1, 62)))
    fixed = exponential * (1.0 - jitter)
    spread = exponential * jitter
    if spread == 0:
        return fixed
    draw = (rng or random).uniform(0.0, spread)
    return fixed + draw
