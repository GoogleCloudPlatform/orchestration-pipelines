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
"""Unit tests for trigger_utils in Airflow 3 adapter."""

from typing import Any

import pytest

from orchestration_pipelines_lib.dag_generator.airflow_adapters.airflow_3.trigger_utils import (  # noqa: E501
    create_event_trigger_task,
)
from orchestration_pipelines_lib.internal_models.triggers import (
    EventModel,
    EventTriggerModel,
    PubSubTriggerModel,
)


def _make_event_trigger(**pubsub_kwargs: Any) -> EventTriggerModel:
    """Builds an event trigger model with a single Pub/Sub event."""
    pubsub_kwargs.setdefault("project_id", "my-gcp-project")
    return EventTriggerModel(
        type="event_trigger",
        events=[
            EventModel(
                name="sales_order_received",
                source=PubSubTriggerModel(
                    subscription="sales-orders-sub", **pubsub_kwargs
                ),
            )
        ],
    )


def test_create_event_trigger_task_creates_asset_schedule():
    """Test EventTriggerModel configures Asset with PubsubPullTrigger."""
    from airflow.providers.google.cloud.triggers.pubsub import (
        PubsubPullTrigger,
    )
    from airflow.sdk import Asset

    dag_kwargs = {"dag_id": "event-driven-sales-pipeline"}
    event_trigger = _make_event_trigger(
        max_messages=5,
        poke_interval="30s",
        impersonation_chain=["sa@my-gcp-project.iam.gserviceaccount.com"],
    )

    create_event_trigger_task(dag_kwargs, event_trigger)

    assert dag_kwargs["catchup"] is False
    schedule_asset = dag_kwargs["schedule"]
    assert isinstance(schedule_asset, Asset)
    assert (
        schedule_asset.uri
        == "op://event-driven-sales-pipeline/sales_order_received"
    )
    assert len(schedule_asset.watchers) == 1
    watcher = schedule_asset.watchers[0]
    assert watcher.name == "sales_order_received"
    assert isinstance(watcher.trigger, PubsubPullTrigger)
    assert watcher.trigger.project_id == "my-gcp-project"
    assert watcher.trigger.subscription == "sales-orders-sub"
    assert watcher.trigger.max_messages == 5
    assert watcher.trigger.ack_messages is True
    assert watcher.trigger.gcp_conn_id == "google_cloud_default"
    assert watcher.trigger.poke_interval == 30.0
    assert watcher.trigger.impersonation_chain == [
        "sa@my-gcp-project.iam.gserviceaccount.com"
    ]


def test_create_event_trigger_task_uses_default_options():
    """Test unset poke interval and impersonation chain use defaults."""
    dag_kwargs = {"dag_id": "event-driven-sales-pipeline"}
    event_trigger = _make_event_trigger(poke_interval="")

    create_event_trigger_task(dag_kwargs, event_trigger)

    trigger = dag_kwargs["schedule"].watchers[0].trigger
    assert trigger.max_messages == 1
    assert trigger.poke_interval == 10.0
    assert trigger.impersonation_chain is None


@pytest.mark.parametrize(
    ("dag_kwargs", "make_event_trigger", "error_pattern"),
    [
        pytest.param(
            {"dag_id": "event-driven-sales-pipeline"},
            lambda: _make_event_trigger(project_id=""),
            "Event 'sales_order_received' has no Pub/Sub project ID",
            id="empty_project_id",
        ),
        pytest.param(
            {"dag_id": "event-driven-sales-pipeline"},
            lambda: EventTriggerModel(type="event_trigger", events=[]),
            "An event trigger requires at least one event",
            id="no_events",
        ),
        pytest.param(
            {},
            _make_event_trigger,
            "An event trigger requires a DAG ID",
            id="missing_dag_id",
        ),
    ],
)
def test_create_event_trigger_task_rejects_invalid_input(
    dag_kwargs, make_event_trigger, error_pattern
):
    """Test invalid event trigger input fails fast without a schedule."""
    event_trigger = make_event_trigger()

    with pytest.raises(ValueError, match=error_pattern):
        create_event_trigger_task(dag_kwargs, event_trigger)

    assert "schedule" not in dag_kwargs
