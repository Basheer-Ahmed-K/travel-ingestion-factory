"""Error taxonomy, classification and retry policy.

The factory records *why* something failed so operators know whether to wait, fix data or chase a team:

TRANSIENT    infrastructure hiccup - retried automatically (every write is idempotent)
SOURCE_DATA  delivered data is wrong or late - retrying cannot help -> quarantine + incident
SCHEMA_DRIFT source changed shape - data kept in Bronze, promotion to Silver needs approval
DEPENDENCY   a dataset another step relies on is missing/stale - publish is held, last good version kept
UNKNOWN      anything else - fail fast and escalate
"""
from __future__ import annotations

import random
import re
import time
from dataclasses import dataclass
from typing import Callable, TypeVar

T = TypeVar("T")

TRANSIENT = "TRANSIENT"
SOURCE_DATA = "SOURCE_DATA"
SCHEMA_DRIFT = "SCHEMA_DRIFT"
DEPENDENCY = "DEPENDENCY"
UNKNOWN = "UNKNOWN"
ERROR_CLASSES = (TRANSIENT, SOURCE_DATA, SCHEMA_DRIFT, DEPENDENCY, UNKNOWN)


class FactoryError(Exception):
    error_class = UNKNOWN


class TransientError(FactoryError):
    error_class = TRANSIENT


class SourceDataError(FactoryError):
    error_class = SOURCE_DATA


class DependencyError(FactoryError):
    error_class = DEPENDENCY


class SqlExecutionError(FactoryError):
    """A SQL statement failed; classified from its message/error code."""

    def __init__(self, message: str, sql: str = "", error_code: str | None = None):
        super().__init__(message)
        self.sql = sql
        self.error_code = error_code


class StepFailed(FactoryError):
    """A pipeline step failed after its retry policy was exhausted."""

    def __init__(self, step_id: str, source_id: str | None, error_class: str, cause: BaseException):
        super().__init__(f"{step_id}[{source_id or '-'}] failed ({error_class}): {cause}")
        self.step_id = step_id
        self.source_id = source_id
        self.error_class = error_class
        self.cause = cause


_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    (TRANSIENT, re.compile(
        r"TEMPORARILY_UNAVAILABLE|SERVICE_UNAVAILABLE|\b503\b|\b429\b|too many requests|timed? ?out|"
        r"deadline exceeded|connection (reset|refused|aborted)|CONCURRENT_APPEND|ConcurrentAppend|"
        r"ConcurrentModification|DELTA_CONCURRENT|RESOURCE_EXHAUSTED|throttl", re.I)),
    (DEPENDENCY, re.compile(
        r"TABLE_OR_VIEW_NOT_FOUND|SCHEMA_NOT_FOUND|PATH_NOT_FOUND|VOLUME_NOT_FOUND|does not exist|"
        r"missing dependency", re.I)),
    (SOURCE_DATA, re.compile(
        r"CAST_INVALID_INPUT|MALFORMED|CORRUPT|INVALID_JSON|DATATYPE_MISMATCH|incompatible schema|bad record",
        re.I)),
]


def classify_error(exc: BaseException) -> str:
    """Map an exception to the factory error taxonomy."""
    if isinstance(exc, FactoryError) and exc.error_class != UNKNOWN:
        return exc.error_class
    text = f"{getattr(exc, 'error_code', '') or ''} {exc}"
    for error_class, pattern in _PATTERNS:
        if pattern.search(text):
            return error_class
    return UNKNOWN


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 3
    base_delay_s: float = 2.0
    backoff: float = 2.0
    max_delay_s: float = 30.0
    retry_on: tuple[str, ...] = (TRANSIENT,)

    def delay(self, attempt: int) -> float:
        base = min(self.max_delay_s, self.base_delay_s * self.backoff ** (attempt - 1))
        return base * (0.8 + 0.4 * random.random())


NO_RETRY = RetryPolicy(max_attempts=1)


def run_with_retry(
    fn: Callable[[int], T],
    policy: RetryPolicy,
    on_failure: Callable[[int, BaseException, str, bool], None] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> tuple[T, int]:
    """Run ``fn(attempt)``; retry only error classes in ``policy.retry_on``. Returns (result, attempts)."""
    attempt = 0
    while True:
        attempt += 1
        try:
            return fn(attempt), attempt
        except Exception as exc:  # noqa: BLE001 - classification decides what happens next
            error_class = classify_error(exc)
            will_retry = error_class in policy.retry_on and attempt < policy.max_attempts
            if on_failure:
                on_failure(attempt, exc, error_class, will_retry)
            if not will_retry:
                raise
            sleep(policy.delay(attempt))
