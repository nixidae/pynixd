"""The wait before a binary cache asks again, against `src/libstore-tests/filetransfer-retry.cc` (nixidae/nixidae#1700).

`computeRetryDelayMs` is `retry_delay_ms`, which `builtin:fetchurl` and the HTTP and S3 caches share.
"""

from __future__ import annotations

import random

import pytest

from pynixd_store.transfer_retry import retry_delay_ms
from tests._conftest.nix_golden import unaccounted

SOURCE = "libstore-tests/filetransfer-retry.cc"

PORTED = {
    "RetryDelayDeterministicTest.yieldsExpectedDelay",
    "computeRetryDelayMs.jitter_stays_in_bounds",
    "computeRetryDelayMs.jitter_with_retry_after_floor",
    "computeRetryDelayMs.zero_base_jitter_returns_zero",
    "computeRetryDelayMs.jitter_with_ceil_zero",
    "computeRetryDelayMs.jitter_ceiled_one",
}

NOT_PORTED: dict[str, str] = {}

DATA: dict[str, str | None] = {}

U32_MAX = 2**32 - 1

# description, attempt, base, ceiling, Retry-After, expected: `RetryDelayDeterministicTest`'s table, in its order.
DETERMINISTIC = [
    ("exponential_attempt1", 1, 100, 60000, None, 100),
    ("exponential_attempt2", 2, 100, 60000, None, 200),
    ("exponential_attempt3", 3, 100, 60000, None, 400),
    ("exponential_attempt4", 4, 100, 60000, None, 800),
    ("exponential_attempt5", 5, 100, 60000, None, 1600),
    ("ceil_at_5000", 10, 100, 5000, None, 5000),
    ("base_exceeds_ceil", 1, 10000, 5000, None, 5000),
    ("base_equals_ceil_a1", 1, 500, 500, None, 500),
    ("base_equals_ceil_a5", 5, 500, 500, None, 500),
    ("base_equals_ceil_a10", 10, 500, 500, None, 500),
    ("ceil_zero_a1", 1, 100, 0, None, 0),
    ("ceil_zero_a5", 5, 100, 0, None, 0),
    ("retry_after_exceeds_computed", 1, 100, 60000, 3000, 3000),
    ("retry_after_under_computed", 4, 100, 60000, 500, 800),
    ("retry_after_above_ceil", 1, 100, 60000, 120000, 120000),
    ("retry_after_zero", 1, 100, 60000, 0, 100),
    ("retry_after_equals_ceil", 1, 100, 60000, 60000, 60000),
    ("retry_after_equals_computed", 3, 100, 60000, 400, 400),
    ("rate_limit_a1", 1, 5000, 60000, None, 5000),
    ("rate_limit_a2", 2, 5000, 60000, None, 10000),
    ("rate_limit_a3", 3, 5000, 60000, None, 20000),
    ("rate_limit_a4", 4, 5000, 60000, None, 40000),
    ("rate_limit_a5", 5, 5000, 60000, None, 60000),
    ("rate_limit_retry_after_under", 2, 5000, 60000, 3000, 10000),
    ("attempt_zero", 0, 100, 60000, None, 100),
    ("attempt_one", 1, 100, 60000, None, 100),
    ("shift_clamp_at_32", 32, 1, U32_MAX, None, 2147483648),
    ("shift_clamp_at_33", 33, 1, U32_MAX, None, 2147483648),
    ("zero_base", 1, 0, 60000, None, 0),
    ("base_one_a1", 1, 1, 60000, None, 1),
    ("base_one_a2", 2, 1, 60000, None, 2),
    ("base_one_a11", 11, 1, 60000, None, 1024),
    ("uint_max_base_small_ceil", 1, U32_MAX, 1000, None, 1000),
    ("uint_max_ceil", 1, 100, U32_MAX, None, 100),
    ("overflow_attempt100", 100, 1000, 60000, None, 60000),
    ("overflow_attempt1M", 1000000, 100, 60000, None, 60000),
]


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


@pytest.mark.parametrize(
    ("attempt", "base", "ceiling", "retry_after", "expected"),
    [case[1:] for case in DETERMINISTIC],
    ids=[case[0] for case in DETERMINISTIC],
)
def test_yields_expected_delay(attempt: int, base: int, ceiling: int, retry_after: int | None, expected: int) -> None:
    assert retry_delay_ms(attempt, base, ceiling, retry_after, jitter=False, rng=random.Random(0)) == expected


def test_jitter_stays_in_bounds() -> None:
    rng = random.Random(42)
    assert all(retry_delay_ms(3, 100, 60000, None, jitter=True, rng=rng) <= 400 for _ in range(1000))


def test_jitter_with_retry_after_floor() -> None:
    rng = random.Random(42)
    assert all(5000 <= retry_delay_ms(1, 100, 60000, 5000, jitter=True, rng=rng) <= 5100 for _ in range(1000))


def test_zero_base_jitter_returns_zero() -> None:
    assert retry_delay_ms(1, 0, 60000, None, jitter=True, rng=random.Random(0)) == 0


def test_jitter_with_ceil_zero() -> None:
    assert retry_delay_ms(1, 100, 0, None, jitter=True, rng=random.Random(42)) == 0


def test_jitter_ceiled_one() -> None:
    rng = random.Random(42)
    seen = {retry_delay_ms(1, 1, 1, None, jitter=True, rng=rng) for _ in range(100)}
    assert seen == {0, 1}
