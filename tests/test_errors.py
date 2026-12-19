import pytest

from factory.errors import (
    DEPENDENCY,
    SOURCE_DATA,
    TRANSIENT,
    UNKNOWN,
    RetryPolicy,
    SourceDataError,
    SqlExecutionError,
    TransientError,
    classify_error,
    run_with_retry,
)


@pytest.mark.parametrize("exc, expected", [
    (TransientError("x"), TRANSIENT),
    (SqlExecutionError("HTTP 503 Service Unavailable"), TRANSIENT),
    (SqlExecutionError("[DELTA_CONCURRENT_APPEND] files were added"), TRANSIENT),
    (SqlExecutionError("[TABLE_OR_VIEW_NOT_FOUND] basheer_k.silver.x cannot be found"), DEPENDENCY),
    (SqlExecutionError("[CAST_INVALID_INPUT] 'abc' cannot be cast"), SOURCE_DATA),
    (ValueError("something odd"), UNKNOWN),
])
def test_classification(exc, expected):
    assert classify_error(exc) == expected


def test_transient_errors_are_retried_then_succeed():
    calls = []

    def fn(attempt):
        calls.append(attempt)
        if attempt == 1:
            raise TransientError("503")
        return "ok"

    result, attempts = run_with_retry(fn, RetryPolicy(max_attempts=3), sleep=lambda s: None)
    assert (result, attempts, calls) == ("ok", 2, [1, 2])


def test_source_data_errors_are_not_retried():
    seen = []

    def fn(attempt):
        seen.append(attempt)
        raise SourceDataError("bad file")

    with pytest.raises(SourceDataError):
        run_with_retry(fn, RetryPolicy(max_attempts=3), on_failure=lambda *a: None, sleep=lambda s: None)
    assert seen == [1]


def test_retries_stop_at_max_attempts():
    with pytest.raises(TransientError):
        run_with_retry(lambda a: (_ for _ in ()).throw(TransientError("429")), RetryPolicy(max_attempts=2),
                       sleep=lambda s: None)
