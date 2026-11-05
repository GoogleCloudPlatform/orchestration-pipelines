# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""Tests for exponential backoff retry policy."""

import pytest

pytest.importorskip("airflow.sdk.definitions.retry_policy")

from orchestration_pipelines_lib.dag_generator.airflow_adapters.airflow_3.backoff_retry_policy import (  # noqa: E402
    DEFAULT_BACKOFF_MULTIPLIER,
    BackoffRetryPolicy,
)


@pytest.mark.parametrize(
    (
        "initial_delay",
        "multiplier",
        "max_delay",
        "try_number",
        "randomize_jitter",
        "expected_delay",
    ),
    [
        (
            "15s",
            4.0,
            "10m",
            3,
            False,
            240,
        ),
        (
            "20s",
            3.0,
            "2m",
            3,
            False,
            120,
        ),
        (
            "10s",
            3.0,
            None,
            1000,
            False,
            86400,
        ),
        (
            "30s",
            2.0,
            "20m",
            3,
            True,
            120,
        ),
    ],
)
def test_evaluate_delay(
    initial_delay,
    multiplier,
    max_delay,
    try_number,
    randomize_jitter,
    expected_delay,
):
    """Tests evaluating retry delays with and without jitter."""
    backoff = BackoffRetryPolicy(
        initial_delay=initial_delay,
        multiplier=multiplier,
        max_delay=max_delay,
        randomize_jitter=randomize_jitter,
    )

    result = backoff.evaluate(
        exception=None,
        try_number=try_number,
        max_tries=try_number + 1,
    )

    if randomize_jitter:
        delay_sec = result.retry_delay.total_seconds()
        assert (
            expected_delay * 0.7 <= delay_sec <= expected_delay * 0.9
            or expected_delay * 1.1 <= delay_sec <= expected_delay * 1.3
        )
    else:
        assert result.retry_delay.total_seconds() == expected_delay
    assert (
        result.reason
        == f"Exponential backoff retry attempt {try_number}/{try_number + 1}"
    )


def test_serialization():
    """Tests serializing and deserializing BackoffRetryPolicy."""
    policy = BackoffRetryPolicy("15s", 3.0, "10m", True)
    data = policy.serialize()
    restored = BackoffRetryPolicy.deserialize(data)
    assert policy == restored
    assert policy != "different_type"


def test_evaluate_missing_initial_delay():
    """Tests evaluate returns default decision when initial_delay is missing."""
    policy = BackoffRetryPolicy(None, 2.0, None, False)
    decision = policy.evaluate(Exception("err"), try_number=1, max_tries=3)
    assert decision.action.value == "default"


def test_evaluate_zero_initial_delay():
    """Tests evaluate returns default decision when initial_delay is 0s."""
    policy = BackoffRetryPolicy("0s", 2.0, "10m", False)
    decision = policy.evaluate(Exception("err"), try_number=1, max_tries=3)
    assert decision.action.value == "default"


@pytest.mark.parametrize(
    "bad_multiplier",
    [True, False, float("nan"), float("inf"), float("-inf"), 0, -1.0, "bad"],
)
def test_invalid_multiplier_falls_back_to_default(bad_multiplier):
    """Tests normalization of invalid multiplier values to default 2.0."""
    policy = BackoffRetryPolicy("10s", multiplier=bad_multiplier)  # type: ignore[arg-type]
    assert policy.multiplier == DEFAULT_BACKOFF_MULTIPLIER


@pytest.mark.parametrize(
    ("try_number", "max_tries"),
    [
        (1, 0),
        (1, -1),
        (4, 3),
        (5, 4),
    ],
)
def test_exhausted_retries_returns_default(try_number, max_tries):
    """Tests evaluate returns default decision when retries are exhausted."""
    policy = BackoffRetryPolicy("10s", 2.0, "10m", False)
    decision = policy.evaluate(
        Exception("err"), try_number=try_number, max_tries=max_tries
    )
    assert decision.action.value == "default"


def test_overflow_error_with_large_max_delay():
    """Tests OverflowError settles at max_delay even if max_delay > 24h."""
    policy = BackoffRetryPolicy(
        "10s", multiplier=2.0, max_delay="48h", randomize_jitter=False
    )
    decision = policy.evaluate(
        Exception("err"), try_number=1000, max_tries=1001
    )
    assert decision.retry_delay.total_seconds() == 48 * 3600.0


def test_jitter_floor_and_ceiling_guardrails():
    """Tests jitter respects lower bound (initial_delay) and upper bound (max_delay)."""
    policy = BackoffRetryPolicy(
        initial_delay="60s",
        multiplier=2.0,
        max_delay="65s",
        randomize_jitter=True,
    )
    for _ in range(50):
        decision = policy.evaluate(None, try_number=2, max_tries=3)  # type: ignore[arg-type]
        delay = decision.retry_delay.total_seconds()
        assert 60.0 <= delay <= 65.0


def test_repr():
    """Tests __repr__ format for BackoffRetryPolicy dataclass."""
    policy = BackoffRetryPolicy("15s", 3.0, "10m", True)
    assert (
        repr(policy)
        == "BackoffRetryPolicy(initial_delay='15s', multiplier=3.0, max_delay='10m', randomize_jitter=True)"
    )
