"""
Unit tests for execute_with_retry().
Tests attempt count, delay sequence, RetryExhausted contents,
and immediate re-raise for non-retryable exceptions.
Requirements: 6.1–6.7
"""
import pytest
from datetime import timedelta
from plugins.models import RetryPolicy, RetryExhausted
from plugins.retry import execute_with_retry, TaskResult, AttemptError


def no_sleep(seconds: float) -> None:
    """Test double for time.sleep — does nothing."""
    pass


def make_policy(
    max_retries: int = 3,
    retry_delay_seconds: float = 1.0,
    exponential_backoff: bool = False,
    max_retry_delay_seconds: float = 60.0,
    retryable_exceptions: list[str] | None = None,
) -> RetryPolicy:
    return RetryPolicy(
        max_retries=max_retries,
        retry_delay=timedelta(seconds=retry_delay_seconds),
        retry_exponential_backoff=exponential_backoff,
        max_retry_delay=timedelta(seconds=max_retry_delay_seconds),
        retryable_exceptions=retryable_exceptions or [],
    )


class TestSuccessPath:
    def test_succeeds_on_first_attempt(self):
        """Requirement 6.6: return result immediately on first successful attempt."""
        result = execute_with_retry(
            lambda: "hello", {}, make_policy(), _sleep_fn=no_sleep
        )
        assert result.success is True
        assert result.result == "hello"
        assert result.attempts == 1

    def test_succeeds_on_second_attempt(self):
        calls = [0]

        def fn():
            calls[0] += 1
            if calls[0] < 2:
                raise ValueError("first fail")
            return "ok"

        result = execute_with_retry(fn, {}, make_policy(max_retries=3), _sleep_fn=no_sleep)
        assert result.success is True
        assert result.attempts == 2
        assert calls[0] == 2

    def test_passes_kwargs_to_task_fn(self):
        def fn(x, y):
            return x + y

        result = execute_with_retry(fn, {"x": 3, "y": 4}, make_policy(), _sleep_fn=no_sleep)
        assert result.result == 7


class TestRetryExhausted:
    def test_raises_retry_exhausted_after_max_retries(self):
        """Requirement 6.1: at most max_retries + 1 total attempts."""
        calls = [0]

        def always_fails():
            calls[0] += 1
            raise ValueError("fail")

        with pytest.raises(RetryExhausted) as exc_info:
            execute_with_retry(always_fails, {}, make_policy(max_retries=3), _sleep_fn=no_sleep)

        assert calls[0] == 4  # 1 initial + 3 retries
        assert exc_info.value.task_name == "unknown_task"
        assert len(exc_info.value.attempt_errors) == 4

    def test_retry_exhausted_contains_all_attempt_errors(self):
        """RetryExhausted must contain full attempt history."""
        def always_fails():
            raise RuntimeError("boom")

        with pytest.raises(RetryExhausted) as exc_info:
            execute_with_retry(
                always_fails, {}, make_policy(max_retries=2), _sleep_fn=no_sleep
            )

        errors = exc_info.value.attempt_errors
        assert len(errors) == 3
        for i, err in enumerate(errors):
            assert err.attempt == i
            assert isinstance(err.exception, RuntimeError)

    def test_zero_retries_fails_after_one_attempt(self):
        """max_retries=0 means exactly 1 attempt total."""
        calls = [0]

        def always_fails():
            calls[0] += 1
            raise ValueError("fail")

        with pytest.raises(RetryExhausted):
            execute_with_retry(always_fails, {}, make_policy(max_retries=0), _sleep_fn=no_sleep)

        assert calls[0] == 1

    def test_task_name_in_retry_exhausted(self):
        def always_fails():
            raise ValueError("fail")

        with pytest.raises(RetryExhausted) as exc_info:
            execute_with_retry(
                always_fails, {}, make_policy(), task_name="my_extract_task",
                _sleep_fn=no_sleep
            )

        assert "my_extract_task" in str(exc_info.value)
        assert exc_info.value.task_name == "my_extract_task"


class TestExponentialBackoff:
    def test_delay_doubles_each_attempt(self):
        """Requirement 6.2: delay doubles with exponential backoff."""
        sleep_calls: list[float] = []

        def always_fails():
            raise ValueError("fail")

        with pytest.raises(RetryExhausted):
            execute_with_retry(
                always_fails, {},
                make_policy(max_retries=4, retry_delay_seconds=1.0, exponential_backoff=True),
                _sleep_fn=lambda s: sleep_calls.append(s)
            )

        # Delays should be: 1, 2, 4, 8 (4 retries = 4 sleeps)
        assert sleep_calls == [1.0, 2.0, 4.0, 8.0]

    def test_delay_capped_at_max_retry_delay(self):
        """Requirement 6.3: delay never exceeds max_retry_delay."""
        sleep_calls: list[float] = []

        def always_fails():
            raise ValueError("fail")

        with pytest.raises(RetryExhausted):
            execute_with_retry(
                always_fails, {},
                make_policy(
                    max_retries=5,
                    retry_delay_seconds=1.0,
                    exponential_backoff=True,
                    max_retry_delay_seconds=3.0,
                ),
                _sleep_fn=lambda s: sleep_calls.append(s)
            )

        # Delays: 1, 2, 3, 3, 3 (capped at 3)
        assert sleep_calls == [1.0, 2.0, 3.0, 3.0, 3.0]

    def test_no_backoff_uses_constant_delay(self):
        """Without exponential backoff, delay stays constant."""
        sleep_calls: list[float] = []

        def always_fails():
            raise ValueError("fail")

        with pytest.raises(RetryExhausted):
            execute_with_retry(
                always_fails, {},
                make_policy(max_retries=3, retry_delay_seconds=2.0, exponential_backoff=False),
                _sleep_fn=lambda s: sleep_calls.append(s)
            )

        assert sleep_calls == [2.0, 2.0, 2.0]

    def test_no_sleep_after_last_attempt(self):
        """No sleep should occur after the final failed attempt."""
        sleep_calls: list[float] = []

        def always_fails():
            raise ValueError("fail")

        with pytest.raises(RetryExhausted):
            execute_with_retry(
                always_fails, {},
                make_policy(max_retries=2),
                _sleep_fn=lambda s: sleep_calls.append(s)
            )

        # 2 retries = 2 sleeps (not 3 — no sleep after last attempt)
        assert len(sleep_calls) == 2


class TestNonRetryableExceptions:
    def test_non_retryable_exception_raised_immediately(self):
        """Requirement 6.4: non-retryable exceptions re-raised without consuming retries."""
        calls = [0]

        def raises_type_error():
            calls[0] += 1
            raise TypeError("not retryable")

        policy = make_policy(
            max_retries=5,
            retryable_exceptions=["ValueError", "ConnectionError"],
        )

        with pytest.raises(TypeError, match="not retryable"):
            execute_with_retry(raises_type_error, {}, policy, _sleep_fn=no_sleep)

        assert calls[0] == 1  # only 1 attempt — no retries consumed

    def test_retryable_exception_uses_full_budget(self):
        """Retryable exceptions consume the full retry budget."""
        calls = [0]

        def raises_value_error():
            calls[0] += 1
            raise ValueError("retryable")

        policy = make_policy(
            max_retries=3,
            retryable_exceptions=["ValueError"],
        )

        with pytest.raises(RetryExhausted):
            execute_with_retry(raises_value_error, {}, policy, _sleep_fn=no_sleep)

        assert calls[0] == 4  # 1 + 3 retries

    def test_empty_retryable_exceptions_retries_all(self):
        """Empty retryable_exceptions list means all exceptions are retryable."""
        calls = [0]

        def raises_anything():
            calls[0] += 1
            raise RuntimeError("any error")

        policy = make_policy(max_retries=2, retryable_exceptions=[])

        with pytest.raises(RetryExhausted):
            execute_with_retry(raises_anything, {}, policy, _sleep_fn=no_sleep)

        assert calls[0] == 3  # all retries consumed


class TestRetryPolicyValidation:
    def test_max_retries_zero_is_valid(self):
        """Requirement 6.7: max_retries=0 is valid (no retries, 1 attempt)."""
        result = execute_with_retry(
            lambda: "ok", {}, make_policy(max_retries=0), _sleep_fn=no_sleep
        )
        assert result.success is True
