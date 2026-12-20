"""When Nix's file transfer asks again, and how long it waits: ``maybeRetry`` (``filetransfer.cc:942``).

``builtin:fetchurl`` and the HTTP and S3 binary caches share it, as Nix's ``FileTransfer`` serves both.
"""

from __future__ import annotations

import re
import time
from email.utils import parsedate_to_datetime
from enum import StrEnum
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    import random

    from .builder.settings import TransferSettings


class ErrorKind(StrEnum):
    """``FileTransfer::Error`` (``filetransfer.hh``)."""

    NOT_FOUND = "NotFound"
    FORBIDDEN = "Forbidden"
    UNAUTHORIZED = "Unauthorized"
    MISC = "Misc"
    TRANSIENT = "Transient"


S3_RETRYABLE: Final = frozenset(
    {
        "IncompleteBody",
        "InternalError",
        "InternalFailure",
        "InternalServerError",
        "RequestExpired",
        "RequestTimeout",
        "RequestTimeTooSkewed",
        "RequestThrottled",
        "SlowDown",
        "ServiceUnavailable",
        "Throttling",
        "ThrottledException",
    }
)
"""S3's retryable XML error codes (``filetransfer.cc:794``)."""

S3_ERROR_CODE: Final = re.compile(r"<Error>.*?<Code>([^<]+)</Code>", re.DOTALL)

RATE_LIMITED: Final = frozenset({429, 503})
"""The statuses that wait from ``filetransfer-retry-delay-rate-limited`` (``filetransfer.cc:953``)."""

_U32_MAX: Final = 2**32 - 1


def s3_retryable(status: int, body: str | None) -> bool:
    """Whether *body* holds an S3 error code that asking again can mend (``filetransfer.cc:787``)."""
    if status not in (400, 403, 500, 503) or body is None:
        return False
    match = S3_ERROR_CODE.search(body)
    return match is not None and match.group(1) in S3_RETRYABLE


def status_kind(status: int) -> ErrorKind | None:
    """The kind an HTTP *status* gives a failed transfer, or ``None`` when the status decides nothing."""
    if status in (404, 410):
        return ErrorKind.NOT_FOUND
    if status in (401, 407):
        return ErrorKind.UNAUTHORIZED
    if status == 403:
        return ErrorKind.FORBIDDEN
    if (400 <= status < 500 and status not in (408, 429)) or status in (501, 505, 511):
        return ErrorKind.MISC
    return None


def http_error_kind(status: int, body: str | None) -> ErrorKind:
    """The kind of a failed HTTP request; *status* 0 is no answer at all, which is transient."""
    if s3_retryable(status, body):
        return ErrorKind.TRANSIENT
    return status_kind(status) or ErrorKind.TRANSIENT


def retry_delay_ms(
    attempt: int, base_ms: int, ceil_ms: int, retry_after_ms: int | None, *, jitter: bool, rng: random.Random
) -> int:
    """``computeRetryDelayMs`` (``filetransfer.cc:64``) over ``clampedExponential`` (``filetransfer-impl.hh:23``)."""
    shift = min(attempt - 1 if attempt else 0, 31)
    backoff = min(base_ms << shift, ceil_ms)
    floor = retry_after_ms or 0
    if not jitter:
        return max(floor, backoff)
    ceiling = min(floor + backoff, _U32_MAX)
    if ceiling <= floor:
        return floor
    return rng.randint(floor, ceiling)


def retry_after_ms(value: str) -> int | None:
    """``Retry-After``: seconds, or an HTTP date (``filetransfer.cc:440``)."""
    if value.isdigit():
        return min(int(value) * 1000, _U32_MAX)
    try:
        date = parsedate_to_datetime(value).timestamp()
    except (TypeError, ValueError):
        return None
    return min(max(int(date - time.time()), 0) * 1000, _U32_MAX)


def next_delay_ms(
    settings: TransferSettings, attempt: int, status: int, retry_after: int | None, rng: random.Random
) -> int:
    """The wait before attempt *attempt* + 1, after a transient failure with *status*."""
    base = settings.retry_delay_rate_limited_ms if status in RATE_LIMITED else settings.retry_delay_ms
    return retry_delay_ms(
        attempt, base, settings.retry_max_delay_ms, retry_after, jitter=settings.retry_jitter, rng=rng
    )
