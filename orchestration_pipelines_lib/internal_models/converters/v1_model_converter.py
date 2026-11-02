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
"""Converts v1 protobuf pipeline models to internal pydantic models."""

# pylint: disable=protected-access

from __future__ import annotations

import logging
import os
import re
from collections.abc import Collection, Iterable, Mapping
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml
from google.protobuf import json_format

from orchestration_pipelines_lib.internal_models import (
    actions as internal_actions,
)
from orchestration_pipelines_lib.internal_models import (
    pipeline as internal_pipeline,
)
from orchestration_pipelines_lib.internal_models import (
    triggers as internal_triggers,
)
from orchestration_pipelines_lib.internal_models.actions import (
    DataprocGceExistingClusterConfigurationModel,
)
from orchestration_pipelines_lib.utils.dict_utils import (
    dict_to_struct,
    normalize_proto_json,
    normalize_struct,
    struct_to_dict,
)
from orchestration_pipelines_lib.utils.file_manager import (
    FileManager,
    OrchestrationPipelinesInvalidPathError,
)
from orchestration_pipelines_models.pipeline_v1_model.pipeline_validation import (
    PipelineValidator,
)
from orchestration_pipelines_models.pipeline_v1_model.protos import (
    orchestration_pipeline_pb2 as v1_pipeline_protos,
)

if TYPE_CHECKING:
    from google.cloud.dataform_v1.types.dataform import WorkflowInvocation
    from google.cloud.dataproc_v1.types.clusters import ClusterConfig
    from google.cloud.dataproc_v1.types.shared import (
        EnvironmentConfig,
        RuntimeConfig,
    )
    from google.protobuf.message import Message


class AirflowTriggerRule(StrEnum):
    """Trigger rules supported by Airflow."""

    ALL_SUCCESS = "all_success"
    ALL_FAILED = "all_failed"
    ALL_DONE = "all_done"
    ONE_FAILED = "one_failed"
    ONE_SUCCESS = "one_success"
    ALWAYS = "always"


_TRIGGER_RULE_MAPPING = {
    v1_pipeline_protos.TriggerRule.all_success: AirflowTriggerRule.ALL_SUCCESS,
    v1_pipeline_protos.TriggerRule.all_failed: AirflowTriggerRule.ALL_FAILED,
    v1_pipeline_protos.TriggerRule.all_done: AirflowTriggerRule.ALL_DONE,
    v1_pipeline_protos.TriggerRule.one_failed: AirflowTriggerRule.ONE_FAILED,
    v1_pipeline_protos.TriggerRule.one_success: AirflowTriggerRule.ONE_SUCCESS,
    v1_pipeline_protos.TriggerRule.always: AirflowTriggerRule.ALWAYS,
}

_OUTPUT_VALUE_REF_RE = re.compile(
    r"'(?:\\.|[^'\\])*'|\"(?:\\.|[^\"\\])*\""
    r"|(?<![.\w])outputs\s*"
    r"(?:\.\s*([A-Za-z0-9_-]+)|\[\s*(?:'([^'\\]+)'|\"([^\"\\]+)\")\s*\])\s*"
    r"(?:\.\s*value\b|\[\s*['\"]value['\"]\s*\])"
)

# Static file/URI attributes already resolved at DAG parse time (non-parameterizable)
# that are preserved from `base_action` during runtime reconversion.
_PRE_RESOLVED_STATIC_ACTION_ATTRS = (
    "filename",
    "py_files",
    "archives",
    "source",
    "dataform_project_path",
    "fetch_output_value",
    "_v1_action_bytes",
)
_RESOURCE_PROFILE_PREFIXES = (
    "engine.dataproc_serverless.resource_profile",
    "engine.dataproc_on_gce.ephemeral_cluster.resource_profile",
)
_RESOURCE_PROFILE_PATH_KEYS = frozenset(
    f"{prefix}.{field}"
    for prefix in _RESOURCE_PROFILE_PREFIXES
    for field in ("path", "external_config_path")
)


class _PassthroughFileManager:
    """Thread-safe FileManager proxy that skips static GCS URI checks."""

    def __init__(self, delegate: FileManager):
        self._delegate = delegate

    def read(self, file_path: Any) -> str:
        return self._delegate.read(file_path)

    def resolve_path(self, file_path: Any) -> Any:
        return self._delegate.resolve_path(file_path)

    def extract_relative_path(self, full_path: Any, *args: Any) -> str:
        return self._delegate.extract_relative_path(full_path, *args)

    @staticmethod
    def resolve_to_gcs_uri(file_path: Any) -> str:
        return str(file_path)

    @staticmethod
    def to_gcs_uri(resolved_path: Any) -> str:
        return str(resolved_path)


class ConverterV1ToInternal:
    """Converts v1 pipeline models (protobufs) to internal models."""

    def __init__(self, file_manager: FileManager):
        """Initializes ConverterV1ToInternal with a file manager."""
        self.file_manager = file_manager

    def _convert_retry_policy(
        self,
        retry_policy_proto: v1_pipeline_protos.RetryPolicy | None,
    ) -> internal_actions.RetryPolicyModel | None:
        """Converts a RetryPolicy protobuf message to internal model."""
        if not retry_policy_proto or not retry_policy_proto.HasField(
            "max_retries"
        ):
            return None

        strategy_name = retry_policy_proto.WhichOneof("strategy")
        fixed_delay_model = None
        exponential_backoff_model = None
        if strategy_name == "fixed_delay":
            fixed_delay_model = internal_actions.FixedDelayStrategyModel(
                retry_delay=retry_policy_proto.fixed_delay.retry_delay
            )
        elif strategy_name == "exponential_backoff":
            eb = retry_policy_proto.exponential_backoff
            exponential_backoff_model = (
                internal_actions.ExponentialBackoffStrategyModel(
                    initial_delay=eb.initial_delay,
                    max_delay=eb.max_delay or None,
                    multiplier=eb.multiplier if eb.multiplier > 0 else 2.0,
                    randomize_jitter=eb.randomize_jitter,
                )
            )

        return internal_actions.RetryPolicyModel(
            max_retries=retry_policy_proto.max_retries,
            fixed_delay=fixed_delay_model,
            exponential_backoff=exponential_backoff_model,
        )

    def _convert_defaults_retry_policy(
        self,
        defaults: v1_pipeline_protos.Defaults | None = None,
    ) -> internal_actions.RetryPolicyModel | None:
        """Resolves retry policy from pipeline defaults."""
        if defaults:
            if defaults.HasField("retry_policy"):
                return self._convert_retry_policy(defaults.retry_policy)
            if defaults.HasField("execution_config"):
                return internal_actions.RetryPolicyModel(
                    max_retries=defaults.execution_config.retries,
                    fixed_delay=internal_actions.FixedDelayStrategyModel(
                        retry_delay="5m"
                    ),
                )
        return None

    def _convert_action_retry_policy(
        self,
        action: Message,
        defaults: v1_pipeline_protos.Defaults | None = None,
    ) -> internal_actions.RetryPolicyModel | None:
        """Resolves retry policy using hierarchy: action level first,
        then defaults.
        """
        if action.HasField("retry_policy"):
            return self._convert_retry_policy(action.retry_policy)

        return self._convert_defaults_retry_policy(defaults)

    def _convert_trigger_rule(self, trigger_rule_val: int) -> str:
        if (
            trigger_rule_val
            == v1_pipeline_protos.TriggerRule.trigger_rule_undefined
        ):
            return AirflowTriggerRule.ALL_SUCCESS.value

        mapped_val = _TRIGGER_RULE_MAPPING.get(trigger_rule_val)
        if not mapped_val:
            rule_name = v1_pipeline_protos.TriggerRule.Name(trigger_rule_val)
            raise ValueError(
                f"Unsupported or unmapped trigger rule: {rule_name}"
            )
        return mapped_val.value

    def _base_action_kwargs(
        self,
        action: Any,
        defaults: v1_pipeline_protos.Defaults | None = None,
        execution_timeout: str | None = None,
    ) -> dict[str, Any]:
        """Builds common ActionBaseModel keyword arguments."""
        return {
            "name": action.name,
            "execution_timeout": (
                execution_timeout
                if execution_timeout is not None
                else (action.execution_timeout or None)
            ),
            "depends_on": list(action.depends_on),
            "trigger_rule": self._convert_trigger_rule(action.trigger_rule),
            "retry_policy": self._convert_action_retry_policy(action, defaults),
            "run_if": action.run_if or None,
            "dynamic_bindings": dict(action.dynamic_bindings) or None,
        }

    def _convert_parameters(
        self, parameters: Mapping[str, v1_pipeline_protos.Parameter]
    ) -> dict[str, internal_pipeline.ParameterModel] | None:
        """Converts Parameter protobuf map to internal ParameterModel dict."""
        if not parameters:
            return None
        return {
            name: internal_pipeline.ParameterModel(
                type=v1_pipeline_protos.Parameter.Type.Name(param.type),
                default=normalize_proto_json(
                    json_format.MessageToDict(param.default_value)
                ),
                description=param.description or None,
            )
            for name, param in parameters.items()
        }

    @staticmethod
    def _get_value_referenced_actions(
        actions: Iterable[v1_pipeline_protos.Action],
    ) -> set[str]:
        """Returns action names whose '.value' output is referenced in CEL."""
        referenced: set[str] = set()
        for wrapper in actions:
            if not (action_type := wrapper.WhichOneof("action")):
                continue
            actual = getattr(wrapper, action_type)
            for expr in filter(
                None, (*actual.dynamic_bindings.values(), actual.run_if)
            ):
                for match in _OUTPUT_VALUE_REF_RE.finditer(expr):
                    if name := (
                        match.group(1) or match.group(2) or match.group(3)
                    ):
                        referenced.add(name)
        return referenced

    @staticmethod
    def _merge_proto(base: Any, override: Any) -> Any:
        if not override:
            return base
        if base:
            getattr(base, "_pb", base).MergeFrom(
                getattr(override, "_pb", override)
            )
            return base
        return override

    def _normalize_environment_config(
        self, environment_config_msg: Message
    ) -> EnvironmentConfig:
        from google.cloud.dataproc_v1.types.shared import EnvironmentConfig

        return normalize_struct(environment_config_msg, EnvironmentConfig)

    def _normalize_runtime_config(
        self, runtime_config_msg: Message
    ) -> RuntimeConfig:
        from google.cloud.dataproc_v1.types.shared import RuntimeConfig

        return normalize_struct(runtime_config_msg, RuntimeConfig)

    def _normalize_cluster_config(
        self, cluster_config_msg: Message
    ) -> ClusterConfig:
        from google.cloud.dataproc_v1.types.clusters import ClusterConfig

        return normalize_struct(cluster_config_msg, ClusterConfig)

    def _normalize_workflow_invocation(
        self, workflow_invocation_msg: Message
    ) -> WorkflowInvocation:
        from google.cloud.dataform_v1.types.dataform import (
            WorkflowInvocation,
        )

        return normalize_struct(workflow_invocation_msg, WorkflowInvocation)

    def _get_gce_cluster_config(self, resource_profile_msg: Message) -> dict:
        """Parses a resource profile message for Dataproc on GCE.

        Args:
            resource_profile_msg: The resource profile protobuf message to
                parse.

        Returns:
            A dictionary containing the parsed cluster configuration.
        """
        from google.cloud.dataproc_v1.types.clusters import ClusterConfig

        cluster_config = None
        config_type = resource_profile_msg.WhichOneof("config")

        if config_type == "inline":
            inline_config = resource_profile_msg.inline
            cluster_config_msg = (
                inline_config.config
                if inline_config.config
                else inline_config.cluster_config
            )
            cluster_config = self._normalize_cluster_config(cluster_config_msg)
        elif config_type in ["path", "external_config_path"]:
            path = (
                resource_profile_msg.path
                if config_type == "path"
                else resource_profile_msg.external_config_path
            )
            if path:
                path_to_read = self.file_manager.resolve_path(path)
                cluster_config_dict = yaml.safe_load(
                    self.file_manager.read(path_to_read)
                )
                config_data = {}
                if (
                    isinstance(cluster_config_dict, dict)
                    and "definition" in cluster_config_dict
                    and isinstance(cluster_config_dict["definition"], dict)
                    and "config" in cluster_config_dict["definition"]
                ):
                    config_data = cluster_config_dict["definition"]["config"]

                cluster_config = dict_to_struct(config_data, ClusterConfig)
        overrides = resource_profile_msg.overrides
        if overrides:
            overrides_struct = (
                overrides.config
                if overrides.config
                else overrides.cluster_config
            )
            cluster_config = self._merge_proto(
                cluster_config, self._normalize_cluster_config(overrides_struct)
            )

        return struct_to_dict(cluster_config._pb) if cluster_config else {}

    def _get_serverless_resource_profile(
        self,
        resource_profile_msg: Message,
    ) -> internal_actions.ResourceProfile:
        """Parses a resource profile message for Dataproc Serverless.

        Args:
            resource_profile_msg: The resource profile protobuf message to
                parse.

        Returns:
            An internal ResourceProfile model populated with the configuration.
        """
        from google.protobuf import struct_pb2

        runtime_config_msg = struct_pb2.Struct()
        environment_config_msg = struct_pb2.Struct()
        config_type = resource_profile_msg.WhichOneof("config")

        if config_type == "inline":
            inline_config = resource_profile_msg.inline
            runtime_config_msg = inline_config.runtime_config
            environment_config_msg = inline_config.environment_config
        elif config_type in ["path", "external_config_path"]:
            path = (
                resource_profile_msg.path
                if config_type == "path"
                else resource_profile_msg.external_config_path
            )
            if path:
                resolved_path = self.file_manager.resolve_path(path)
                resolved_config = yaml.safe_load(
                    self.file_manager.read(resolved_path)
                )
                config_definition = resolved_config.get("definition") or {}
                runtime_config_struct = struct_pb2.Struct()
                runtime_config_struct.update(
                    config_definition.get("runtimeConfig")
                    or config_definition.get("runtime_config")
                    or {}
                )
                runtime_config_msg = runtime_config_struct

                environment_config_struct = struct_pb2.Struct()
                environment_config_struct.update(
                    config_definition.get("environmentConfig")
                    or config_definition.get("environment_config")
                    or {}
                )
                environment_config_msg = environment_config_struct

        runtime_config = self._normalize_runtime_config(runtime_config_msg)
        environment_config = self._normalize_environment_config(
            environment_config_msg
        )

        overrides = resource_profile_msg.overrides
        if overrides:
            if overrides.runtime_config:
                runtime_config = self._merge_proto(
                    runtime_config,
                    self._normalize_runtime_config(overrides.runtime_config),
                )
            if overrides.environment_config:
                environment_config = self._merge_proto(
                    environment_config,
                    self._normalize_environment_config(
                        overrides.environment_config
                    ),
                )

        return internal_actions.ResourceProfile(
            runtime_config=(
                struct_to_dict(runtime_config._pb) if runtime_config else {}
            ),
            environment_config=(
                struct_to_dict(environment_config._pb)
                if environment_config
                else {}
            ),
        )

    def convert_defaults(
        self, v1_defaults: v1_pipeline_protos.Defaults
    ) -> internal_pipeline.DefaultsModel:
        """Converts Defaults protobuf to internal DefaultsModel."""
        retry_policy = self._convert_defaults_retry_policy(
            v1_defaults
        ) or internal_actions.RetryPolicyModel(max_retries=0)
        return internal_pipeline.DefaultsModel(
            cloudDefault=internal_pipeline.CloudDefaultsModel(
                project=v1_defaults.project_id, region=v1_defaults.location
            ),
            executionConfigDefault=None,
            retryPolicy=retry_policy,
        )

    def _validate_runtime_resource_profile_path(self, raw_path: str) -> None:
        """Validates a dynamically bound resource profile path."""
        if not raw_path:
            return
        if raw_path.startswith("gs://"):
            gcs_bucket = os.environ.get("GCS_BUCKET")
            bucket_name, blob_path = self.file_manager._parse_gcs_uri(raw_path)
            if (
                not gcs_bucket
                or bucket_name != gcs_bucket
                or ".." in blob_path.split("/")
            ):
                raise OrchestrationPipelinesInvalidPathError(
                    f"Runtime-bound GCS resource profile path {raw_path!r} "
                    "is not within the configured GCS_BUCKET."
                )
            return
        if os.path.isabs(raw_path):
            raise OrchestrationPipelinesInvalidPathError(
                "Runtime-bound resource profile path must be relative, "
                f"got {raw_path!r}."
            )
        root = self.file_manager.resolve_path("")
        resolved = self.file_manager.resolve_path(raw_path)
        if (
            not root
            or not resolved
            or not Path(resolved).resolve().is_relative_to(Path(root).resolve())
        ):
            raise OrchestrationPipelinesInvalidPathError(
                f"Runtime-bound resource profile path {raw_path!r} "
                "escapes allowed root directory."
            )

    def reconvert_action(
        self,
        v1_action: v1_pipeline_protos.Action,
        v1_defaults: v1_pipeline_protos.Defaults,
        base_action: internal_pipeline.AnyAction,
        tags: list[str] | None,
        *,
        bound_paths: Collection[str] | None = None,
    ) -> internal_pipeline.AnyAction:
        """Re-converts a resolved Action proto at runtime without static file I/O."""
        action_type = v1_action.WhichOneof("action")
        action_proto = getattr(v1_action, action_type) if action_type else None
        if bound_paths is None and action_proto is not None:
            raw_bindings = getattr(action_proto, "dynamic_bindings", None) or ()
            bound_paths = {
                PipelineValidator.resolve_binding_target(
                    action_proto.DESCRIPTOR, key
                )[1]
                for key in raw_bindings
            }
        resolved_bound_paths = set(bound_paths or ())
        reuse_parsed_resource_profile = not any(
            path == prefix or path.startswith(f"{prefix}.")
            for path in resolved_bound_paths
            for prefix in _RESOURCE_PROFILE_PREFIXES
        )

        # Skip re-reading static Dataproc resource profile YAML files if no
        # resource_profile field was dynamically bound; otherwise validate any
        # dynamically bound profile path before reading.
        if action_proto is not None and hasattr(action_proto, "engine"):
            engine_type = action_proto.engine.WhichOneof("engine")
            profile_holder = None
            if engine_type == "dataproc_serverless":
                profile_holder = action_proto.engine.dataproc_serverless
            elif (
                engine_type == "dataproc_on_gce"
                and action_proto.engine.dataproc_on_gce.WhichOneof("config")
                == "ephemeral_cluster"
            ):
                profile_holder = (
                    action_proto.engine.dataproc_on_gce.ephemeral_cluster
                )
            if profile_holder is not None:
                if reuse_parsed_resource_profile:
                    profile_holder.ClearField("resource_profile")
                elif resolved_bound_paths & _RESOURCE_PROFILE_PATH_KEYS:
                    resource_profile = profile_holder.resource_profile
                    profile_source_field = resource_profile.WhichOneof("config")
                    if profile_source_field in ("path", "external_config_path"):
                        self._validate_runtime_resource_profile_path(
                            getattr(resource_profile, profile_source_field)
                        )

        runtime_converter = ConverterV1ToInternal(
            _PassthroughFileManager(self.file_manager)  # type: ignore[arg-type]
        )
        reconverted_model = runtime_converter.convert_action(
            v1_action, v1_defaults, self._get_labels(tags or [])
        )

        for attr in _PRE_RESOLVED_STATIC_ACTION_ATTRS:
            if hasattr(base_action, attr):
                setattr(reconverted_model, attr, getattr(base_action, attr))

        base_config = getattr(base_action, "config", None)
        reconverted_config = getattr(reconverted_model, "config", None)
        preserved_config_attrs = ("requirements_path",) + (
            ("resource_profile", "cluster_config")
            if reuse_parsed_resource_profile
            else ()
        )
        for attr in preserved_config_attrs:
            if hasattr(base_config, attr) and reconverted_config is not None:
                setattr(reconverted_config, attr, getattr(base_config, attr))
        return reconverted_model

    def convert_to_internal_model(
        self, v1_pipeline_model: v1_pipeline_protos.OrchestrationPipeline
    ) -> internal_pipeline.PipelineModel:
        """Converts a v1 protobuf pipeline model to an internal pipeline model.

        Args:
            v1_pipeline_model: The v1 pipeline model to convert.

        Returns:
            The converted internal pipeline model.
        """
        internal_triggers_list = [
            self.convert_trigger(t, v1_pipeline_model.defaults)
            for t in v1_pipeline_model.triggers
        ]
        labels = self._get_labels(v1_pipeline_model.tags)
        has_default_bindings = any(
            k.startswith("defaults.")
            for k in v1_pipeline_model.dynamic_bindings
        )
        value_referenced = self._get_value_referenced_actions(
            v1_pipeline_model.actions
        )
        internal_actions_list = []
        for action_proto in v1_pipeline_model.actions:
            internal_action = self.convert_action(
                action_proto, v1_pipeline_model.defaults, labels
            )
            # When pipeline-level `defaults` have dynamic CEL bindings, retain a
            # serialized proto snapshot on every action so `runtime_resolver`
            # can re-validate and reconvert the action with resolved defaults.
            if has_default_bindings and not hasattr(
                internal_action, "_v1_action_bytes"
            ):
                internal_action._v1_action_bytes = (
                    action_proto.SerializeToString()
                )
            if isinstance(
                internal_action, internal_actions.BqOperationActionModel
            ):
                internal_action.fetch_output_value = (
                    internal_action.name in value_referenced
                )
            internal_actions_list.append(internal_action)

        internal_defaults = self.convert_defaults(v1_pipeline_model.defaults)

        internal_metadata = internal_pipeline.MetaDataModel(
            pipelineId=v1_pipeline_model.pipeline_id,
            description=v1_pipeline_model.description,
            owner=v1_pipeline_model.owner,
            tags=list(v1_pipeline_model.tags),
        )

        internal_notifications = self.convert_notifications(
            v1_pipeline_model.notifications
        )

        runner_name = v1_pipeline_protos.PipelineRunner.Name(
            v1_pipeline_model.runner
        ).lower()

        pipeline_model = internal_pipeline.PipelineModel(
            metadata=internal_metadata,
            defaults=internal_defaults,
            runner=runner_name,
            triggers=internal_triggers_list,
            actions=internal_actions_list,
            notifications=internal_notifications,
            parameters=self._convert_parameters(v1_pipeline_model.parameters),
            dynamicBindings=dict(v1_pipeline_model.dynamic_bindings) or None,
        )
        # Retain a serialized snapshot of `Defaults` whenever defaults or any
        # action has dynamic bindings so runtime reconversion preserves static
        # `retry_policy` and `execution_config` defaults.
        if has_default_bindings or any(
            hasattr(act, "_v1_action_bytes") for act in internal_actions_list
        ):
            pipeline_model._v1_defaults_bytes = (
                v1_pipeline_model.defaults.SerializeToString()
            )
        return pipeline_model

    def convert_notifications(
        self, notifications: v1_pipeline_protos.Notification
    ) -> internal_pipeline.NotificationModel:
        """Converts Notification protobuf to internal NotificationModel."""
        if not notifications:
            return None
        on_pipeline_failure = None
        on_pipeline_success = None
        if notifications.HasField("on_pipeline_failure"):
            on_pipeline_failure = internal_pipeline.EmailNotificationModel(
                email=list(notifications.on_pipeline_failure.email)
            )
        if notifications.HasField("on_pipeline_success"):
            on_pipeline_success = internal_pipeline.EmailNotificationModel(
                email=list(notifications.on_pipeline_success.email)
            )
        return internal_pipeline.NotificationModel(
            onPipelineFailure=on_pipeline_failure,
            onPipelineSuccess=on_pipeline_success,
        )

    def convert_trigger(
        self,
        trigger: v1_pipeline_protos.Trigger,
        defaults: v1_pipeline_protos.Defaults | None = None,
    ) -> internal_pipeline.AnyTrigger:
        """Converts Trigger protobuf to internal trigger model."""
        trigger_type = trigger.WhichOneof("trigger")
        if trigger_type == "schedule":
            schedule = trigger.schedule
            return internal_triggers.ScheduleTriggerModel(
                type="schedule",
                scheduleInterval=schedule.interval,
                startTime=schedule.start_time,
                endTime=schedule.end_time,
                catchup=schedule.catchup,
                timezone=schedule.timezone,
            )
        if trigger_type == "event_trigger":
            event_trigger = trigger.event_trigger
            events: list[internal_triggers.EventModel] = []
            default_project_id = defaults.project_id if defaults else ""
            for event in event_trigger.events:
                source_type = event.source.WhichOneof("source")
                if source_type != "pubsub":
                    raise TypeError(f"Unknown event source type: {source_type}")
                pubsub = event.source.pubsub
                events.append(
                    internal_triggers.EventModel(
                        name=event.name,
                        source=internal_triggers.PubSubTriggerModel(
                            subscription=pubsub.subscription,
                            project_id=pubsub.project_id or default_project_id,
                            max_messages=pubsub.max_messages or 1,
                            poke_interval=pubsub.poke_interval or "10s",
                            impersonation_chain=(
                                list(pubsub.impersonation_chain)
                                if pubsub.impersonation_chain
                                else None
                            ),
                        ),
                    )
                )
            return internal_triggers.EventTriggerModel(
                type="event_trigger",
                events=events,
                parameters=(
                    dict(event_trigger.parameters)
                    if event_trigger.parameters
                    else None
                ),
            )
        raise TypeError(f"Unknown trigger type: {trigger_type}")

    def convert_action(
        self,
        action: v1_pipeline_protos.Action,
        defaults: v1_pipeline_protos.Defaults,
        shared_labels: dict[str, str],
    ) -> internal_pipeline.AnyAction:
        """Converts Action protobuf to internal action model."""
        match action_type := action.WhichOneof("action"):
            case "python":
                model = self._convert_python_action(action.python, defaults)
            case "pyspark":
                model = self._convert_dataproc_action(
                    action.pyspark, "pyspark", defaults, shared_labels
                )
            case "notebook":
                model = self._convert_dataproc_action(
                    action.notebook, "notebook", defaults, shared_labels
                )
            case "sql":
                model = self._convert_sql_action(
                    action.sql, defaults, shared_labels
                )
            case "pipeline":
                model = self._convert_pipeline_action(
                    action.pipeline, defaults, shared_labels
                )
            case "data_ingestion":
                model = self._convert_data_ingestion_action(
                    action.data_ingestion, defaults, shared_labels
                )
            case "orchestration_pipeline":
                model = self._convert_orchestration_pipeline_action(
                    action.orchestration_pipeline, defaults
                )
            case "ai":
                model = self._convert_ai_action(
                    action.ai, defaults, shared_labels
                )
            case "airflow_task":
                model = self._convert_airflow_task_action(
                    action.airflow_task, defaults, shared_labels
                )
            case _:
                raise TypeError(f"Unknown action type: {action_type}")
        if getattr(action, action_type).dynamic_bindings:
            model._v1_action_bytes = action.SerializeToString()
        return model

    def _convert_python_action(
        self,
        action: v1_pipeline_protos.PythonAction,
        defaults: v1_pipeline_protos.Defaults | None = None,
    ) -> internal_pipeline.AnyAction:
        op_kwargs = (
            normalize_proto_json(struct_to_dict(action.op_kwargs))
            if action.HasField("op_kwargs") and action.op_kwargs
            else None
        )
        base_kwargs = self._base_action_kwargs(action, defaults)

        if action.HasField("environment"):
            env = action.environment
            requirements = None
            requirements_path = None
            if env.HasField("requirements"):
                reqs_wrapper = env.requirements
                req_type = reqs_wrapper.WhichOneof("requirements")
                if req_type == "inline":
                    requirements = list(reqs_wrapper.inline.list)
                elif req_type == "path":
                    requirements_path = self.file_manager.extract_relative_path(
                        self.file_manager.resolve_path(reqs_wrapper.path)
                    )

            return internal_actions.PythonVirtualenvActionModel(
                **base_kwargs,
                type="python-virtual-env",
                filename=self.file_manager.resolve_path(action.main_file_path),
                config=internal_actions.PythonVirtualenvConfigurationModel(
                    python_callable=action.python_callable,
                    op_kwargs=op_kwargs,
                    requirements_path=requirements_path,
                    requirements=requirements,
                    system_site_packages=env.system_site_packages,
                ),
            )
        return internal_actions.PythonScriptActionModel(
            **base_kwargs,
            type="script",
            filename=self.file_manager.resolve_path(action.main_file_path),
            config=internal_actions.PythonScriptConfigurationModel(
                python_callable=action.python_callable,
                op_kwargs=op_kwargs,
            ),
        )

    def _convert_dataproc_action(
        self,
        action,
        action_type: str,
        defaults: v1_pipeline_protos.Defaults,
        shared_labels: dict[str, str],
    ) -> internal_actions.DataprocOperatorActionModel:
        engine_type = action.engine.WhichOneof("engine")
        internal_engine = None
        internal_config = None
        region = None
        impersonation_chain = None

        if engine_type == "dataproc_on_gce":
            gce_engine = action.engine.dataproc_on_gce
            config_type = gce_engine.WhichOneof("config")
            if config_type == "existing_cluster":
                config = gce_engine.existing_cluster
                region = config.location or defaults.location
                impersonation_chain = list(config.impersonation_chain)
                internal_engine = internal_actions.EngineModel(
                    engine_type="dataproc-gce", cluster_mode="existing"
                )
                internal_config = DataprocGceExistingClusterConfigurationModel(
                    cluster_name=config.cluster_name,
                    project_id=config.project_id or defaults.project_id,
                    properties=dict(config.properties),
                )
            elif config_type == "ephemeral_cluster":
                config = gce_engine.ephemeral_cluster
                region = config.location or defaults.location
                impersonation_chain = list(config.impersonation_chain)
                internal_engine = internal_actions.EngineModel(
                    engine_type="dataproc-gce", cluster_mode="ephemeral"
                )
                cluster_config = self._get_gce_cluster_config(
                    config.resource_profile
                )

                internal_config = (
                    internal_actions.DataprocEphemeralConfigurationModel(
                        region=region,
                        project_id=config.project_id or defaults.project_id,
                        cluster_name=config.cluster_name,
                        cluster_config=cluster_config,
                        properties=dict(config.properties),
                    )
                )
        elif engine_type == "dataproc_serverless":
            serverless_engine = action.engine.dataproc_serverless
            region = serverless_engine.location or defaults.location
            impersonation_chain = list(serverless_engine.impersonation_chain)
            internal_engine = internal_actions.EngineModel(
                engine_type="dataproc-serverless"
            )
            resource_profile = self._get_serverless_resource_profile(
                serverless_engine.resource_profile
            )

            internal_config = (
                internal_actions.DataprocCreateBatchOperatorConfigurationModel(
                    resource_profile=resource_profile
                )
            )
        params = dict(action.params) if action.params else None

        merged_labels = dict(shared_labels)
        if action.labels:
            merged_labels.update(dict(action.labels))

        filename = None
        if action.main_file_path:
            filename = self.file_manager.resolve_to_gcs_uri(
                action.main_file_path
            )

        resolved_py_files = (
            self.file_manager.resolve_to_gcs_uri(file)
            for file in getattr(action, "py_files", [])
        )
        py_files = [file for file in resolved_py_files if file is not None]

        archives = [
            self._resolve_archive_uri(uri)
            for uri in getattr(action, "archive_uris", [])
        ]

        output_uri_prefix = getattr(action, "output_uri_prefix", "") or None

        return internal_actions.DataprocOperatorActionModel(
            **self._base_action_kwargs(action, defaults),
            type=action_type,
            filename=filename,
            py_files=py_files,
            query=None,
            region=region,
            labels=merged_labels,
            params=params,
            impersonation_chain=impersonation_chain,
            archives=archives,
            deps_bucket=action.staging_bucket,
            output_uri_prefix=output_uri_prefix,
            engine=internal_engine,
            config=internal_config,
        )

    def _resolve_archive_uri(self, archive_uri: str) -> str:
        """Resolves an archive URI to a GCS blob reference while preserving
        any '#alias'.
        """
        if not archive_uri:
            return ""
        path, sep, alias = archive_uri.partition("#")
        blob_ref = self.file_manager.resolve_to_gcs_uri(path)
        return f"{blob_ref}{sep}{alias}" if sep else blob_ref

    def _convert_sql_action(
        self,
        action: v1_pipeline_protos.SqlAction,
        defaults: v1_pipeline_protos.Defaults,
        shared_labels: dict[str, str],
    ) -> internal_pipeline.AnyAction:
        engine_type = action.engine.WhichOneof("engine")
        query_type = action.query.WhichOneof("query")

        query = None
        filename = None

        if query_type == "inline":
            query = action.query.inline

        elif query_type == "path":
            if engine_type in ["dataproc_serverless", "dataproc_on_gce"]:
                filename = self.file_manager.resolve_to_gcs_uri(
                    action.query.path
                )
            else:
                filename = self.file_manager.resolve_path(action.query.path)

        else:
            raise TypeError(f"Unknown SQL query type: {query_type}")

        merged_labels = dict(shared_labels)
        if action.labels:
            merged_labels.update(dict(action.labels))

        params = dict(action.params) if action.params else None
        base_kwargs = self._base_action_kwargs(action, defaults)

        if engine_type == "bigquery":
            bq_engine = action.engine.bigquery

            return internal_actions.BqOperationActionModel(
                **base_kwargs,
                type="operation",
                engine="bq",
                query=query,
                filename=filename,
                labels=merged_labels,
                impersonation_chain=list(bq_engine.impersonation_chain),
                params=params,
                config=internal_actions.BqOperationConfigurationModel(
                    location=bq_engine.location or defaults.location,
                    destination_table=bq_engine.destination_table,
                ),
            )

        if engine_type == "dataproc_serverless":
            config = action.engine.dataproc_serverless
            region = config.location or defaults.location
            impersonation_chain = list(config.impersonation_chain)
            internal_engine = internal_actions.EngineModel(
                engine_type="dataproc-serverless"
            )
            resource_profile = self._get_serverless_resource_profile(
                config.resource_profile
            )
            internal_config = (
                internal_actions.DataprocCreateBatchOperatorConfigurationModel(
                    resource_profile=resource_profile
                )
            )

            return internal_actions.DataprocOperatorActionModel(
                **base_kwargs,
                type="sql",
                filename=filename,
                query=query,
                labels=merged_labels,
                region=region,
                impersonation_chain=impersonation_chain,
                engine=internal_engine,
                params=params,
                config=internal_config,
            )

        if engine_type == "dataproc_on_gce":
            gce_engine = action.engine.dataproc_on_gce
            config_type = gce_engine.WhichOneof("config")
            region = None
            impersonation_chain = None
            internal_engine = None
            internal_config = None

            if config_type == "existing_cluster":
                config = gce_engine.existing_cluster
                region = config.location or defaults.location
                impersonation_chain = list(config.impersonation_chain)
                internal_engine = internal_actions.EngineModel(
                    engine_type="dataproc-gce", cluster_mode="existing"
                )
                internal_config = DataprocGceExistingClusterConfigurationModel(
                    cluster_name=config.cluster_name,
                    project_id=config.project_id or defaults.project_id,
                    properties=dict(config.properties),
                )
            elif config_type == "ephemeral_cluster":
                config = gce_engine.ephemeral_cluster
                region = config.location or defaults.location
                impersonation_chain = list(config.impersonation_chain)
                internal_engine = internal_actions.EngineModel(
                    engine_type="dataproc-gce", cluster_mode="ephemeral"
                )
                cluster_config = self._get_gce_cluster_config(
                    config.resource_profile
                )

                internal_config = (
                    internal_actions.DataprocEphemeralConfigurationModel(
                        region=region,
                        project_id=config.project_id or defaults.project_id,
                        cluster_name=config.cluster_name,
                        cluster_config=cluster_config,
                        properties=dict(config.properties),
                    )
                )

            return internal_actions.DataprocOperatorActionModel(
                **base_kwargs,
                type="sql",
                filename=filename,
                query=query,
                labels=merged_labels,
                region=region,
                impersonation_chain=impersonation_chain,
                engine=internal_engine,
                params=params,
                config=internal_config,
            )

        raise TypeError(f"Unknown SQL engine type: {engine_type}")

    def _convert_dbt_invocations(
        self,
        invocations_proto,
    ) -> list[internal_actions.DbtInvocationModel]:
        """Converts repeated DbtInvocation proto messages to internal models."""
        return [
            internal_actions.DbtInvocationModel(
                command=inv.command,
                select=list(inv.select) if inv.select else None,
                exclude=list(inv.exclude) if inv.exclude else None,
                vars=dict(inv.vars) if inv.vars else None,
                full_refresh=inv.full_refresh,
                fail_fast=inv.fail_fast,
                threads=inv.threads if inv.threads > 0 else None,
                target=inv.target or None,
                extra_args=list(inv.extra_args) if inv.extra_args else None,
                macro=inv.macro or None,
                args=(
                    normalize_proto_json(struct_to_dict(inv.args))
                    if inv.HasField("args") and inv.args
                    else None
                ),
            )
            for inv in invocations_proto
        ]

    def _convert_dbt_lineage(
        self,
        dbt: v1_pipeline_protos.DbtFrameworkSpec,
        defaults: v1_pipeline_protos.Defaults,
    ) -> internal_actions.DbtLineageModel | None:
        """Converts DbtLineageConfig proto message to internal model."""
        if not dbt.HasField("lineage"):
            return None
        lineage = dbt.lineage
        enabled = lineage.enabled if lineage.HasField("enabled") else True
        if not enabled:
            return internal_actions.DbtLineageModel(enabled=False)

        if lineage.config_path:
            return internal_actions.DbtLineageModel(
                enabled=True,
                namespace=lineage.namespace or None,
                config_path=lineage.config_path,
            )

        transport_type = lineage.transport_type or (
            "http" if lineage.url else "gcplineage"
        )
        if transport_type == "http":
            return internal_actions.DbtLineageModel(
                enabled=True,
                namespace=lineage.namespace or None,
                transport_type="http",
                url=lineage.url or None,
                endpoint=lineage.endpoint or None,
            )

        return internal_actions.DbtLineageModel(
            enabled=True,
            namespace=lineage.namespace or None,
            transport_type="gcplineage",
            project_id=lineage.project_id or defaults.project_id,
            location=lineage.location or defaults.location,
        )

    def _convert_dbt_knowledge_catalog(
        self,
        dbt: v1_pipeline_protos.DbtFrameworkSpec,
        defaults: v1_pipeline_protos.Defaults,
        lineage_enabled: bool,
    ) -> internal_actions.DbtKnowledgeCatalogModel | None:
        """Converts DbtKnowledgeCatalogConfig proto message to internal model."""
        if not dbt.HasField("knowledge_catalog"):
            return None
        kc = dbt.knowledge_catalog
        return internal_actions.DbtKnowledgeCatalogModel(
            entry_group=kc.entry_group,
            project_id=kc.project_id or defaults.project_id,
            location=kc.location or defaults.location,
            storage_uri=kc.storage_uri or None,
            aspects_only=kc.aspects_only,
            skip_bigquery_link=kc.skip_bigquery_link,
            include_entry_links=(
                kc.include_entry_links
                if kc.HasField("include_entry_links")
                else not lineage_enabled
            ),
            async_mode=(kc.async_mode if kc.HasField("async_mode") else True),
        )

    def _convert_pipeline_action(
        self,
        action: v1_pipeline_protos.PipelineAction,
        defaults: v1_pipeline_protos.Defaults,
        shared_labels: dict[str, str] | None = None,
    ) -> internal_pipeline.AnyAction:
        base_kwargs = self._base_action_kwargs(action, defaults)
        framework_type = action.framework.WhichOneof("framework")
        if framework_type == "dbt":
            dbt = action.framework.dbt
            if action.labels:
                logging.warning(
                    "Action %s: 'labels' field is not supported "
                    "for DBT action. Found labels: %s. "
                    "These will be ignored.",
                    action.name,
                    action.labels,
                )
            params = dict(action.params) if action.params else None
            lineage = self._convert_dbt_lineage(dbt, defaults)
            lineage_enabled = bool(lineage and lineage.enabled)
            knowledge_catalog = self._convert_dbt_knowledge_catalog(
                dbt, defaults, lineage_enabled=lineage_enabled
            )
            execution_type = dbt.WhichOneof("execution")
            if execution_type == "airflow_worker":
                if lineage_enabled:
                    raise ValueError(
                        f"Action {action.name}: OpenLineage ('lineage') is "
                        "only supported when executing dbt in isolated mode "
                        "('isolated')."
                    )
                airflow_worker = dbt.airflow_worker
                if airflow_worker.select_models and dbt.invocations:
                    raise ValueError(
                        f"Action {action.name}: 'select_models' and "
                        "'invocations' are mutually exclusive in DBT action."
                    )
                if dbt.invocations:
                    invocations = self._convert_dbt_invocations(dbt.invocations)
                else:
                    invocations = [
                        internal_actions.DbtInvocationModel(
                            command="run",
                            select=list(airflow_worker.select_models),
                        )
                    ]
                return internal_actions.DBTActionModel(
                    **base_kwargs,
                    type="dbt_pipeline",
                    engine="dbt",
                    execution_mode="local",
                    source=internal_actions.DbtLocalExecutionModel(
                        path=self.file_manager.resolve_path(
                            airflow_worker.project_directory_path
                        )
                    ),
                    params=params,
                    invocations=invocations,
                    output_gcs_uri=dbt.output_gcs_uri or None,
                    knowledge_catalog=knowledge_catalog,
                    lineage=lineage,
                )
            if execution_type == "isolated":
                isolated = dbt.isolated
                runtime_type = isolated.WhichOneof("runtime")
                if (
                    runtime_type != "custom_image_uri"
                    or not isolated.custom_image_uri
                ):
                    raise ValueError(
                        f"Action {action.name}: Isolated DBT execution "
                        "requires 'custom_image_uri'."
                    )
                resources = None
                if isolated.HasField("resources") and (
                    isolated.resources.cpu or isolated.resources.memory
                ):
                    resources = internal_actions.ComputeResourcesModel(
                        cpu=isolated.resources.cpu or None,
                        memory=isolated.resources.memory or None,
                    )
                resolved_project_path = self.file_manager.resolve_path(
                    isolated.project_directory_path
                )
                gcs_project_path = (
                    self.file_manager.to_gcs_uri(resolved_project_path)
                    if resolved_project_path is not None
                    else ""
                )
                if dbt.invocations:
                    invocations = self._convert_dbt_invocations(dbt.invocations)
                else:
                    invocations = [
                        internal_actions.DbtInvocationModel(command="run")
                    ]
                return internal_actions.DBTActionModel(
                    **base_kwargs,
                    type="dbt_pipeline",
                    engine="dbt",
                    execution_mode="isolated",
                    source=internal_actions.DbtIsolatedExecutionModel(
                        project_directory_path=gcs_project_path,
                        custom_image_uri=isolated.custom_image_uri,
                        resources=resources,
                    ),
                    params=params,
                    invocations=invocations,
                    output_gcs_uri=dbt.output_gcs_uri or None,
                    knowledge_catalog=knowledge_catalog,
                    lineage=lineage,
                )
            raise ValueError(
                f"Action {action.name}: Unknown or missing DBT execution "
                f"mode: {execution_type}"
            )
        elif framework_type == "dataform":
            dataform = action.framework.dataform
            execution_type = dataform.WhichOneof("execution")
            if execution_type == "airflow_worker":
                airflow_worker = dataform.airflow_worker
                params = dict(action.params) if action.params else None
                shared_labels = shared_labels or {}
                merged_labels = dict(shared_labels)
                if action.labels:
                    merged_labels.update(dict(action.labels))
                return internal_actions.DataformActionModel(
                    **base_kwargs,
                    type="dataform_pipeline",
                    execution_mode="local",
                    dataform_project_path=self.file_manager.resolve_to_gcs_uri(
                        airflow_worker.project_directory_path
                    ),
                    labels=merged_labels,
                    params=params,
                )
            if execution_type == "dataform_service":
                if action.params or any(
                    k == "params" or k.startswith("params.")
                    for k in action.dynamic_bindings
                ):
                    raise ValueError(
                        f"Action {action.name}: `params` are not supported "
                        "when executing Dataform using Dataform Service. "
                        "Please remove `params` or use local execution."
                    )
                if action.labels:
                    logging.warning(
                        "Action %s: 'labels' field is not supported "
                        "for Dataform using Dataform Service. Found labels: "
                        "%s. These will be ignored.",
                        action.name,
                        action.labels,
                    )
                service = dataform.dataform_service
                workflow_invocation = self._normalize_workflow_invocation(
                    service.workflow_invocation
                )
                return internal_actions.DataformActionModel(
                    **base_kwargs,
                    type="dataform_pipeline",
                    execution_mode="service",
                    dataform_service_config=internal_actions.DataformServiceModel(
                        project_id=service.project_id or defaults.project_id,
                        region=service.location or defaults.location,
                        repository_id=service.repository_id,
                        workflow_invocation=(
                            struct_to_dict(workflow_invocation._pb)
                            if workflow_invocation
                            else {}
                        ),
                    ),
                    labels=shared_labels,
                )
        raise TypeError(f"Unknown pipeline framework: {framework_type}")

    def _convert_data_ingestion_action(
        self,
        action: v1_pipeline_protos.DataIngestionAction,
        defaults: v1_pipeline_protos.Defaults,
        shared_labels: dict[str, str],
    ) -> internal_pipeline.AnyAction:
        config_type = action.WhichOneof("config")
        if config_type == "bigquery_dts":
            dts_spec = action.bigquery_dts
            transfer_config_oneof = dts_spec.WhichOneof("transfer_config")
            if not transfer_config_oneof:
                raise ValueError("BigQueryDtsSpec requires a transfer_config.")

            runtime_params = None
            if dts_spec.HasField("runtime_params") and dts_spec.runtime_params:
                runtime_params = struct_to_dict(dts_spec.runtime_params)

            impersonation_chain = None
            if dts_spec.impersonation_chain:
                impersonation_chain = list(dts_spec.impersonation_chain)

            spec_model = internal_actions.BigQueryDtsSpecModel(
                transfer_config_id=dts_spec.transfer_config_id,
                runtime_params=runtime_params,
                requested_run_time=(
                    dts_spec.requested_run_time
                    if dts_spec.WhichOneof("time") == "requested_run_time"
                    else None
                ),
                requested_time_range=(
                    {
                        "start_time": dts_spec.requested_time_range.start_time,
                        "end_time": dts_spec.requested_time_range.end_time,
                    }
                    if dts_spec.WhichOneof("time") == "requested_time_range"
                    else None
                ),
                impersonation_chain=impersonation_chain,
                project_id=dts_spec.project_id or defaults.project_id,
                location=dts_spec.location or defaults.location,
            )

            return internal_actions.DataIngestionActionModel(
                **self._base_action_kwargs(action, defaults),
                type="data_ingestion",
                labels=shared_labels,
                config=spec_model,
            )
        raise TypeError(
            f"Unknown DataIngestionAction config type: {config_type}"
        )

    def _convert_orchestration_pipeline_action(
        self,
        action: v1_pipeline_protos.OrchestrationPipelineAction,
        defaults: v1_pipeline_protos.Defaults,
    ) -> internal_pipeline.AnyAction:
        params = (
            normalize_proto_json(struct_to_dict(action.params))
            if action.HasField("params") and action.params
            else None
        )
        return internal_actions.OrchestrationPipelineActionModel(
            **self._base_action_kwargs(action, defaults),
            type="orchestration_pipeline",
            pipeline_id=action.pipeline_id,
            bundle_id=action.bundle_id,
            wait_for_completion=action.wait_for_completion,
            params=params,
        )

    def _convert_ai_action(
        self,
        action: v1_pipeline_protos.AIAction,
        defaults: v1_pipeline_protos.Defaults,
        shared_labels: dict[str, str],
    ) -> internal_actions.AIActionModel:
        provider_type = action.WhichOneof("provider")
        if provider_type != "agent_platform":
            raise TypeError(f"Unknown AIAction provider type: {provider_type}")

        agent_platform = action.agent_platform
        platform_type = agent_platform.WhichOneof("type")

        merged_labels = dict(shared_labels)
        if action.labels:
            merged_labels.update(dict(action.labels))

        match platform_type:
            case "model_upload":
                return self._convert_model_upload_ai_action(
                    action, defaults, merged_labels
                )

            case "batch_inference":
                return self._convert_batch_inference_ai_action(
                    action, defaults, merged_labels
                )

            case "create_and_run_custom_job":
                return self._convert_create_and_run_custom_job_ai_action(
                    action, defaults, merged_labels
                )

        raise TypeError(f"Unknown AgentPlatform type: {platform_type}")

    def _convert_model_upload_ai_action(
        self,
        action: v1_pipeline_protos.AIAction,
        defaults: v1_pipeline_protos.Defaults,
        merged_labels: dict[str, str],
    ):
        agent_platform = action.agent_platform
        upload_spec = agent_platform.model_upload

        impersonation_chain = None
        if upload_spec.impersonation_chain:
            impersonation_chain = list(upload_spec.impersonation_chain)

        spec_model = internal_actions.AgentPlatformModelUploadSpecModel(
            model_name=upload_spec.model_name,
            description=upload_spec.description or None,
            model_artifact_uri=upload_spec.model_artifact_uri,
            serving_container_image_uri=upload_spec.serving_container_image_uri,
            project_id=agent_platform.project_id or defaults.project_id,
            location=agent_platform.location or defaults.location,
            impersonation_chain=impersonation_chain,
        )

        return internal_actions.AIActionModel(
            **self._base_action_kwargs(action, defaults),
            type="ai",
            provider="agent_platform",
            ai_action_type="model_upload",
            labels=merged_labels,
            config=spec_model,
        )

    def _convert_batch_inference_ai_action(
        self,
        action: v1_pipeline_protos.AIAction,
        defaults: v1_pipeline_protos.Defaults,
        merged_labels: dict[str, str],
    ):
        agent_platform = action.agent_platform
        inference_spec = agent_platform.batch_inference

        impersonation_chain = None
        if inference_spec.impersonation_chain:
            impersonation_chain = list(inference_spec.impersonation_chain)

        gcs_source = None
        if inference_spec.gcs_source:
            gcs_source = list(inference_spec.gcs_source)

        spec_model = internal_actions.AgentPlatformBatchInferenceSpecModel(
            job_display_name=inference_spec.job_display_name,
            model_name=inference_spec.model_name,
            instances_format=inference_spec.instances_format or None,
            predictions_format=inference_spec.predictions_format or None,
            bigquery_source=inference_spec.bigquery_source or None,
            gcs_source=gcs_source,
            bigquery_destination_prefix=(
                inference_spec.bigquery_destination_prefix or None
            ),
            gcs_destination_prefix=(
                inference_spec.gcs_destination_prefix or None
            ),
            project_id=agent_platform.project_id or defaults.project_id,
            location=agent_platform.location or defaults.location,
            impersonation_chain=impersonation_chain,
        )

        return internal_actions.AIActionModel(
            **self._base_action_kwargs(action, defaults),
            type="ai",
            provider="agent_platform",
            ai_action_type="batch_inference",
            labels=merged_labels,
            config=spec_model,
        )

    def _convert_create_and_run_custom_job_ai_action(
        self,
        action: v1_pipeline_protos.AIAction,
        defaults: v1_pipeline_protos.Defaults,
        merged_labels: dict[str, str],
    ) -> internal_pipeline.AIActionModel:
        from google.cloud.aiplatform_v1.types import (
            custom_job as aiplatform_custom_job,
        )

        agent_platform = action.agent_platform
        job_spec = agent_platform.create_and_run_custom_job

        normalized_job = normalize_struct(
            job_spec.custom_job, aiplatform_custom_job.CustomJob
        )

        job_dict = struct_to_dict(normalized_job._pb) if normalized_job else {}

        impersonation_chain = None
        if job_spec.impersonation_chain:
            impersonation_chain = list(job_spec.impersonation_chain)

        spec_model = (
            internal_actions.AgentPlatformCreateAndRunCustomJobSpecModel(
                custom_job=job_dict,
                project_id=agent_platform.project_id or defaults.project_id,
                location=agent_platform.location or defaults.location,
                impersonation_chain=impersonation_chain,
            )
        )

        execution_timeout = (
            job_spec.execution_timeout or action.execution_timeout or None
        )

        return internal_actions.AIActionModel(
            **self._base_action_kwargs(
                action, defaults, execution_timeout=execution_timeout
            ),
            type="ai",
            provider="agent_platform",
            ai_action_type="create_and_run_custom_job",
            labels=merged_labels,
            config=spec_model,
        )

    def _convert_airflow_task_action(
        self,
        action: v1_pipeline_protos.AirflowTaskAction,
        defaults: v1_pipeline_protos.Defaults,
        shared_labels: dict[str, str],
    ) -> internal_pipeline.AnyAction:
        params = (
            normalize_proto_json(struct_to_dict(action.params))
            if action.HasField("params") and action.params
            else None
        )

        return internal_actions.AirflowActionModel(
            **self._base_action_kwargs(action, defaults),
            type="airflow_task",
            operator_class=action.operator_class,
            params=params,
        )

    def _get_labels(self, tags: list[str]):
        labels = {"orchestration_pipeline": "true"}
        for tag in tags:
            if tag.startswith("job:"):
                key, sep, value = tag[4:].partition(":")
                labels[key] = value if sep else "true"
        return labels
