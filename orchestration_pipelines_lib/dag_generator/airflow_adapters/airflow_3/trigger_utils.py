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
"""Trigger utilities for Airflow 3 DAGs."""

from typing import TYPE_CHECKING, Any

from orchestration_pipelines_lib.utils.duration_utils import (
    duration_to_timedelta,
)

if TYPE_CHECKING:
    from orchestration_pipelines_lib.dag_generator.airflow_adapters.common_utils.dag_utils import (  # noqa: E501
        DAGKwargs,
    )
    from orchestration_pipelines_lib.internal_models.triggers import (
        EventTriggerModel,
    )


def create_event_trigger_task(
    dag_kwargs: "DAGKwargs", event_trigger: "EventTriggerModel"
) -> None:
    """Converts an EventTriggerModel into Asset schedule parameters.

    Args:
        dag_kwargs: A dictionary of DAG keyword arguments to update.
        event_trigger: The event trigger configuration object.

    Raises:
        ValueError: If the DAG ID is missing, the trigger has no events, or
            an event has no Pub/Sub project ID.
    """
    from airflow.providers.google.cloud.triggers.pubsub import (
        PubsubPullTrigger,
    )
    from airflow.sdk import Asset, AssetWatcher

    dag_id = dag_kwargs.get("dag_id")
    if not dag_id:
        raise ValueError("An event trigger requires a DAG ID.")
    if not event_trigger.events:
        raise ValueError("An event trigger requires at least one event.")

    assets = []
    for event in event_trigger.events:
        pubsub = event.source
        if not pubsub.project_id:
            # Triggers run in the triggerer, where expressions such as a
            # CEL-bound `defaults.project_id` are never resolved.
            raise ValueError(
                f"Event '{event.name}' has no Pub/Sub project ID. Set "
                "'pubsub.project_id' on the event source, or set "
                "'defaults.project_id' to a literal value: expressions are "
                "not resolved for triggers."
            )
        poke_interval = (
            duration_to_timedelta(pubsub.poke_interval).total_seconds()
            if pubsub.poke_interval
            else 10.0
        )
        trigger_kwargs: dict[str, Any] = {
            "project_id": pubsub.project_id,
            "subscription": pubsub.subscription,
            "max_messages": pubsub.max_messages,
            "ack_messages": True,
            "gcp_conn_id": "google_cloud_default",
            "poke_interval": poke_interval,
        }
        if pubsub.impersonation_chain:
            trigger_kwargs["impersonation_chain"] = pubsub.impersonation_chain

        pubsub_trigger = PubsubPullTrigger(**trigger_kwargs)
        assets.append(
            Asset(
                f"op://{dag_id}/{event.name}",
                watchers=[
                    AssetWatcher(
                        name=event.name,
                        trigger=pubsub_trigger,
                    )
                ],
            )
        )

    dag_kwargs["schedule"] = assets[0] if len(assets) == 1 else assets
    dag_kwargs["catchup"] = False
