import random

import pytest

from resjobs import backoff_delay


def test_without_jitter_the_delay_doubles():
    delays = [backoff_delay(n, base=1.0, cap=1000.0, jitter=0.0) for n in range(1, 8)]
    assert delays == [1, 2, 4, 8, 16, 32, 64]


def test_delay_never_shrinks_from_one_attempt_to_the_next():
    for seed in range(200):
        rng = random.Random(seed)
        delays = [backoff_delay(n, base=0.5, cap=10_000.0, rng=rng) for n in range(1, 12)]
        assert delays == sorted(delays), delays


def test_delay_ranges_increase_with_attempts():
    rng = random.Random(1)
    for attempt in range(1, 10):
        samples = [backoff_delay(attempt, base=1.0, cap=10_000.0, rng=rng) for _ in range(50)]
        upper = 2 ** (attempt - 1)
        assert all(upper / 2 <= s <= upper for s in samples)


def test_jitter_spreads_the_delays():
    rng = random.Random(7)
    samples = {round(backoff_delay(5, base=1.0, rng=rng), 6) for _ in range(20)}
    assert len(samples) > 1


def test_cap_is_respected():
    rng = random.Random(3)
    for attempt in range(1, 100):
        assert backoff_delay(attempt, base=1.0, cap=30.0, rng=rng) <= 30.0
    assert backoff_delay(1000, base=1.0, cap=30.0, jitter=0.0) == 30.0


@pytest.mark.parametrize(
    "kwargs",
    [{"attempt": 0}, {"attempt": 1, "jitter": 1.5}, {"attempt": 1, "base": -1}],
)
def test_bad_arguments(kwargs):
    with pytest.raises(ValueError):
        backoff_delay(**kwargs)
