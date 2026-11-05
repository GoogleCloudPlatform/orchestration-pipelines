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
"""Airflow 3 RetryPolicy implementation for exponential backoff strategy."""

import math
from dataclasses import dataclass
from typing import Any

from airflow.sdk.definitions.retry_policy import RetryDecision, RetryPolicy

from orchestration_pipelines_lib.dag_generator.airflow_adapters.common_utils.retry_resolver import (
    DEFAULT_BACKOFF_MULTIPLIER,
    DEFAULT_RANDOMIZE_JITTER,
    calculate_exponential_backoff_delay,
)


@dataclass(frozen=True)
class BackoffRetryPolicy(RetryPolicy):
    """Exponential backoff retry policy for Airflow 3.3+."""

    initial_delay: str | None
    multiplier: float = DEFAULT_BACKOFF_MULTIPLIER
    max_delay: str | None = None
    randomize_jitter: bool = DEFAULT_RANDOMIZE_JITTER

    def __post_init__(self) -> None:
        mult = self.multiplier
        if (
            isinstance(mult, bool)
            or not isinstance(mult, (int, float))
            or not math.isfinite(mult)
            or mult <= 0
        ):
            mult = DEFAULT_BACKOFF_MULTIPLIER
        object.__setattr__(self, "multiplier", float(mult))

    def evaluate(
        self,
        exception: BaseException,
        try_number: int,
        max_tries: int,
        context: Any = None,
    ) -> RetryDecision:
        if not isinstance(self.initial_delay, str) or not self.initial_delay:
            return RetryDecision.default()

        attempt = max(1, try_number)
        if max_tries <= 0 or attempt > max_tries:
            return RetryDecision.default()

        delay = calculate_exponential_backoff_delay(
            initial_delay=self.initial_delay,
            multiplier=self.multiplier,
            max_delay=self.max_delay,
            randomize_jitter=self.randomize_jitter,
            try_number=attempt,
        )

        if delay.total_seconds() <= 0:
            return RetryDecision.default()

        reason = f"Exponential backoff retry attempt {attempt}/{max_tries}"
        return RetryDecision.retry(delay=delay, reason=reason)

    def serialize(self) -> dict[str, Any]:
        return {
            "__type": "BackoffRetryPolicy",
            "initial_delay": self.initial_delay,
            "multiplier": self.multiplier,
            "max_delay": self.max_delay,
            "randomize_jitter": self.randomize_jitter,
        }

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> "BackoffRetryPolicy":
        return cls(
            initial_delay=data.get("initial_delay"),
            multiplier=data.get("multiplier", DEFAULT_BACKOFF_MULTIPLIER),
            max_delay=data.get("max_delay"),
            randomize_jitter=data.get(
                "randomize_jitter", DEFAULT_RANDOMIZE_JITTER
            ),
        )
