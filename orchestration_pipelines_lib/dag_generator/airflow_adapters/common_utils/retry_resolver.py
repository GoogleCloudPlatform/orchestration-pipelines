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
"""Centralized utility for resolving retry policies into Airflow arguments."""

import math
import random
from collections.abc import Callable
from datetime import timedelta
from typing import Any

from orchestration_pipelines_lib.internal_models.actions import RetryPolicyModel
from orchestration_pipelines_lib.utils.duration_utils import (
    duration_to_timedelta,
)

DEFAULT_BACKOFF_MULTIPLIER = 2.0
DEFAULT_RANDOMIZE_JITTER = False
DEFAULT_MAX_RETRY_DELAY_SECONDS = 86400.0  # 24 hours

try:
    from airflow.sdk.definitions.retry_policy import (
        RetryDecision,  # noqa: F401
        RetryPolicy,  # noqa: F401
    )

    AIRFLOW_3_RETRY_SUPPORTED = True
except ImportError:
    AIRFLOW_3_RETRY_SUPPORTED = False

CUSTOM_RETRY_POLICY_KEY = "_op_custom_retry_policy"


def calculate_exponential_backoff_delay(
    initial_delay: str | None,
    multiplier: float | int | None = DEFAULT_BACKOFF_MULTIPLIER,
    max_delay: str | None = None,
    randomize_jitter: bool = DEFAULT_RANDOMIZE_JITTER,
    try_number: int = 1,
) -> timedelta:
    """Calculates exponential backoff delay with jitter and cap.

    Args:
        initial_delay: ISO-8601 or shorthand duration string for initial delay.
        multiplier: Multiplier factor for each subsequent attempt.
        max_delay: Maximum delay cap as a duration string.
        randomize_jitter: Whether to apply +/- 10% to 30% randomized jitter.
        try_number: 1-based attempt number.

    Returns:
        Calculated retry delay as a timedelta object.
    """
    if not isinstance(initial_delay, str) or not initial_delay:
        return timedelta(seconds=0)

    base_sec = duration_to_timedelta(initial_delay).total_seconds()
    if base_sec <= 0:
        return timedelta(seconds=0)

    if (
        isinstance(multiplier, bool)
        or not isinstance(multiplier, (int, float))
        or not math.isfinite(multiplier)
        or multiplier <= 0
    ):
        multiplier = DEFAULT_BACKOFF_MULTIPLIER

    attempt = max(1, try_number)
    try:
        delay_sec = base_sec * (float(multiplier) ** (attempt - 1))
    except OverflowError:
        delay_sec = float("inf")

    if isinstance(max_delay, str) and max_delay:
        max_sec = duration_to_timedelta(max_delay).total_seconds()
    else:
        max_sec = DEFAULT_MAX_RETRY_DELAY_SECONDS

    delay_sec = min(delay_sec, max_sec)

    if randomize_jitter:
        # 10% to 30% of the calculated delay
        jitter_factor = random.uniform(0.10, 0.30)
        jitter_amount = delay_sec * jitter_factor

        # Apply +/- randomly
        sign = random.choice([-1, 1])
        delay_sec += sign * jitter_amount

        # Safety guardrails:
        # 1. Never drop below initial_delay (prevent negative or near-zero values)
        # 2. Never exceed max_sec (either defined or fallback)
        delay_sec = max(base_sec, delay_sec)
        delay_sec = min(delay_sec, max_sec)

    return timedelta(seconds=max(0.0, delay_sec))


class RetryResolver:
    """Resolves pipeline and action retry policies into Airflow arguments."""

    @staticmethod
    def calculate_delay(retry_policy: Any, try_number: int = 1) -> timedelta:
        """Calculates retry delay for a given attempt based on retry policy.

        Args:
            retry_policy: The RetryPolicyModel or retry configuration object.
            try_number: Current execution attempt number (1-indexed).

        Returns:
            Calculated retry delay as a timedelta object.
        """
        if not retry_policy:
            return timedelta(seconds=0)

        fixed_delay = getattr(retry_policy, "fixed_delay", None)
        if fixed_delay:
            retry_delay = getattr(fixed_delay, "retry_delay", None)
            if isinstance(retry_delay, str) and retry_delay:
                return duration_to_timedelta(retry_delay)

        exp_backoff = getattr(retry_policy, "exponential_backoff", None)
        if exp_backoff:
            return calculate_exponential_backoff_delay(
                initial_delay=getattr(exp_backoff, "initial_delay", None),
                multiplier=getattr(
                    exp_backoff, "multiplier", DEFAULT_BACKOFF_MULTIPLIER
                ),
                max_delay=getattr(exp_backoff, "max_delay", None),
                randomize_jitter=getattr(
                    exp_backoff, "randomize_jitter", DEFAULT_RANDOMIZE_JITTER
                ),
                try_number=try_number,
            )

        return timedelta(seconds=0)

    @classmethod
    def get_retry_delay_callable(
        cls, retry_policy: Any
    ) -> Callable[[Any], timedelta]:
        """Returns a callable computing retry_delay from Airflow context.

        Args:
            retry_policy: The RetryPolicyModel or retry configuration object.

        Returns:
            A callable accepting an Airflow context and returning a timedelta.
        """

        def _retry_delay_callable(context: Any) -> timedelta:
            ti = None
            if isinstance(context, dict):
                ti = context.get("ti") or context.get("task_instance")
            elif context is not None:
                ti = getattr(context, "ti", None) or getattr(
                    context, "task_instance", None
                )
            try_num = getattr(ti, "try_number", 1) if ti is not None else 1
            if not isinstance(try_num, int):
                try_num = 1
            return cls.calculate_delay(retry_policy, try_number=try_num)

        return _retry_delay_callable

    @classmethod
    def resolve_policy_kwargs(cls, retry_policy: Any) -> dict[str, Any]:
        """Resolves a RetryPolicyModel into Airflow retry keyword arguments.

        Includes standard Airflow retry arguments ('retries', 'retry_delay')
        as well as the custom retry policy object under
        '_op_custom_retry_policy' for wrapper operators to inherit.

        Args:
            retry_policy: The RetryPolicyModel or retry configuration object.

        Returns:
            A dictionary of resolved Airflow retry keyword arguments.
        """
        kwargs: dict[str, Any] = {}
        if not retry_policy:
            return kwargs

        max_retries = getattr(retry_policy, "max_retries", None)
        if isinstance(max_retries, int):
            kwargs["retries"] = max_retries

        fixed_delay = getattr(retry_policy, "fixed_delay", None)
        if fixed_delay:
            retry_delay = getattr(fixed_delay, "retry_delay", None)
            if isinstance(retry_delay, str) and retry_delay:
                kwargs["retry_delay"] = duration_to_timedelta(retry_delay)

        exp_backoff = getattr(retry_policy, "exponential_backoff", None)
        if exp_backoff:
            initial_delay = getattr(exp_backoff, "initial_delay", None)
            if isinstance(initial_delay, str) and initial_delay:
                kwargs["retry_delay"] = duration_to_timedelta(initial_delay)

                max_delay = getattr(exp_backoff, "max_delay", None)
                if isinstance(max_delay, str) and max_delay:
                    kwargs["max_retry_delay"] = duration_to_timedelta(max_delay)

                if AIRFLOW_3_RETRY_SUPPORTED:
                    from ..airflow_3.backoff_retry_policy import (
                        BackoffRetryPolicy,
                    )

                    multi = getattr(
                        exp_backoff, "multiplier", DEFAULT_BACKOFF_MULTIPLIER
                    )
                    jitter = getattr(
                        exp_backoff,
                        "randomize_jitter",
                        DEFAULT_RANDOMIZE_JITTER,
                    )
                    kwargs["retry_policy"] = BackoffRetryPolicy(
                        initial_delay, multi, max_delay, jitter
                    )
                else:
                    kwargs["retry_exponential_backoff"] = True

        if kwargs or isinstance(retry_policy, RetryPolicyModel):
            if AIRFLOW_3_RETRY_SUPPORTED:
                kwargs.setdefault("retry_policy", None)
            kwargs[CUSTOM_RETRY_POLICY_KEY] = retry_policy

        return kwargs

    @classmethod
    def resolve_default_args(cls, defaults: Any) -> dict[str, Any]:
        """Resolves pipeline defaults into DAG default_args retry entries.

        Prioritizes 'retryPolicy' on defaults, falling back to the deprecated
        'executionConfigDefault.retries' if no retryPolicy settings exist,
        and finally to system default 'retries = 0'.

        Args:
            defaults: The DefaultsModel object from the pipeline model.

        Returns:
            A dictionary of retry arguments to merge into DAG default_args.
        """
        if not defaults:
            return {"retries": 0}

        retry_policy = getattr(defaults, "retryPolicy", None)
        retry_kwargs = cls.resolve_policy_kwargs(retry_policy)
        has_retry_policy = bool(retry_kwargs)

        if not has_retry_policy:
            exec_config = getattr(defaults, "executionConfigDefault", None)
            if (
                exec_config
                and hasattr(exec_config, "retries")
                and isinstance(exec_config.retries, int)
            ):
                retry_kwargs["retries"] = exec_config.retries

        retry_kwargs.setdefault("retries", 0)
        return retry_kwargs

    @classmethod
    def resolve_action_kwargs(cls, action: Any) -> dict[str, Any]:
        """Resolves action-level retry_policy into Airflow operator kwargs.

        Args:
            action: The action configuration object.

        Returns:
            A dictionary of retry kwargs for the operator constructor.
        """
        retry_policy = getattr(action, "retry_policy", None)
        return cls.resolve_policy_kwargs(retry_policy)
