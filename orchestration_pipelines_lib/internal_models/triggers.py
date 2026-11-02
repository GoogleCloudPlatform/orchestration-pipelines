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

"""Declarative configuration trigger models."""

# pylint: disable=invalid-name,missing-class-docstring

from dataclasses import dataclass
from typing import Literal, Optional


@dataclass
class ScheduleTriggerModel:
    type: Literal["schedule"]
    scheduleInterval: str
    startTime: str
    catchup: bool
    endTime: Optional[str] = None
    timezone: Optional[str] = "UTC"


@dataclass
class PubSubTriggerModel:
    """Pub/Sub pull trigger configuration for an event source.

    Attributes:
        subscription: Pub/Sub subscription name to pull messages from.
        project_id: GCP project ID, or empty string if unset.
        max_messages: Maximum number of messages pulled per poke.
        poke_interval: Duration string between polling attempts.
        impersonation_chain: Service accounts to impersonate, or None if unset.
    """

    subscription: str
    project_id: str = ""
    max_messages: int = 1
    poke_interval: str = "10s"
    impersonation_chain: list[str] | None = None


@dataclass
class EventModel:
    """Single named event within an event trigger.

    Attributes:
        name: Event name, unique within the trigger.
        source: Configuration of the source that emits the event.
    """

    name: str
    source: PubSubTriggerModel


@dataclass
class EventTriggerModel:
    """Event-driven trigger configuration for a pipeline.

    Attributes:
        type: Discriminator literal identifying an event trigger.
        events: Events watched by this trigger.
        parameters: Mapping of pipeline parameter names to CEL templates, or
            None when no trigger parameters are configured.
    """

    type: Literal["event_trigger"]
    events: list[EventModel]
    parameters: dict[str, str] | None = None
