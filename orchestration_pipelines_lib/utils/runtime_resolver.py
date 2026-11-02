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
"""Dynamic binding resolution, runtime context building, and operator mixin."""

from __future__ import annotations

import base64
import binascii
import copy
import dataclasses
import datetime
import itertools
import json
import logging
from collections.abc import Callable, Iterable, Mapping
from enum import StrEnum
from typing import Any

from orchestration_pipelines_lib.internal_models.actions import (
    AIActionModel,
    BqOperationActionModel,
    DataformActionModel,
    DataIngestionActionModel,
    DataprocOperatorActionModel,
    DBTActionModel,
    PythonScriptActionModel,
    PythonVirtualenvActionModel,
)
from orchestration_pipelines_lib.internal_models.converters import (
    v1_model_converter,
)
from orchestration_pipelines_lib.utils import (
    cel_evaluator,
    dict_utils,
    file_manager,
    versioned_file_manager,
)
from orchestration_pipelines_lib.utils import output_harvester as harvester
from orchestration_pipelines_lib.utils.cel_evaluator import (
    evaluate_cel_expression as evaluate_cel_expression,
)
from orchestration_pipelines_lib.utils.dataform_validator import (
    validate_local_dataform_operator,
)
from orchestration_pipelines_lib.utils.metrics import (
    ActionExecutionEngine,
    ActionExecutionType,
)
from orchestration_pipelines_lib.utils.sql_validator import (
    interpolate_bq_query_params,
    validate_bq_destination_table_dict,
    validate_dataproc_sql_variables,
)
from orchestration_pipelines_models.pipeline_v1_model.pipeline_validation import (
    PipelineValidator,
)
from orchestration_pipelines_models.pipeline_v1_model.protos import (
    orchestration_pipeline_pb2 as v1_pipeline_protos,
)
from orchestration_pipelines_models.utils import cel_utils

try:
    # Airflow 3.2+ relocates core control-flow exceptions under `airflow.sdk`.
    import airflow.sdk.exceptions as _af_exc  # pyright: ignore
    from airflow.sdk.exceptions import (  # pyright: ignore
        AirflowSkipException,
        TaskDeferred,
    )
except ImportError:  # pragma: no cover
    import airflow.exceptions as _af_exc  # pyright: ignore
    from airflow.exceptions import (  # pyright: ignore
        AirflowSkipException,
        TaskDeferred,
    )

_NON_FAILURE_SIGNAL_NAMES = frozenset(
    {
        "AirflowSkipException",
        "TaskDeferred",
        "AirflowRescheduleException",
        "DagRunTriggerException",
        "DownstreamTasksSkipped",
    }
)
_NON_FAILURE_SIGNALS = tuple(
    {
        AirflowSkipException,
        TaskDeferred,
        *(
            cls
            for name in _NON_FAILURE_SIGNAL_NAMES
            if isinstance(cls := getattr(_af_exc, name, None), type)
        ),
    }
)

logger = logging.getLogger(__name__)


class TaskRole(StrEnum):
    """Role of an Airflow operator within a single task or TaskGroup action."""

    MAIN = "main"
    CREATE_CLUSTER = "create_cluster"
    SUBMIT_JOB = "submit_job"
    DELETE_CLUSTER = "delete_cluster"
    DTS_START = "dts_start"
    DTS_SENSOR = "dts_sensor"


TASK_ROLE_MAIN = TaskRole.MAIN.value
TASK_ROLE_CREATE_CLUSTER = TaskRole.CREATE_CLUSTER.value
TASK_ROLE_SUBMIT_JOB = TaskRole.SUBMIT_JOB.value
TASK_ROLE_DELETE_CLUSTER = TaskRole.DELETE_CLUSTER.value
TASK_ROLE_DTS_START = TaskRole.DTS_START.value
TASK_ROLE_DTS_SENSOR = TaskRole.DTS_SENSOR.value

ENTRY_TASK_ROLES = frozenset(
    {TaskRole.MAIN, TaskRole.CREATE_CLUSTER, TaskRole.DTS_START}
)
OUTPUT_TASK_ROLES = frozenset(
    {TaskRole.MAIN, TaskRole.SUBMIT_JOB, TaskRole.DTS_SENSOR}
)

PROTECTED_AIRFLOW_TASK_ATTRS = frozenset(
    {
        "task_id",
        "dag",
        "dag_id",
        "task_group",
        "owner",
        "start_date",
        "end_date",
        "depends_on_past",
        "execution_timeout",
        "trigger_rule",
        "doc_md",
        "retries",
        "retry_delay",
        "retry_exponential_backoff",
        "max_retry_delay",
        "on_failure_callback",
        "on_success_callback",
        "on_retry_callback",
        "on_execute_callback",
        "on_skipped_callback",
        "retry_policy",
    }
)

_GCP_ACTION_TYPES = (
    BqOperationActionModel,
    DataprocOperatorActionModel,
    DataIngestionActionModel,
    AIActionModel,
)
_PARAM_TYPES: dict[str, type | tuple[type, ...]] = {
    "number": (int, float),
    "boolean": bool,
    "string": str,
    "array": (list, tuple),
}

OperatorKwargsBuilder = Callable[..., Mapping[str, Any]]
_default_kwargs_builder: OperatorKwargsBuilder | None = None


def register_operator_kwargs_builder(
    builder: OperatorKwargsBuilder | None,
) -> None:
    """Registers the default builder mapping resolved models to operator kwargs."""
    global _default_kwargs_builder
    _default_kwargs_builder = builder


def is_non_failure_signal(err: BaseException) -> bool:
    """Returns True for Airflow control-flow signals (skip/defer/reschedule)."""
    return (
        isinstance(err, _NON_FAILURE_SIGNALS)
        or type(err).__name__ in _NON_FAILURE_SIGNAL_NAMES
    )


def filter_airflow_task_params(
    params: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Filters private and protected Airflow operator attributes from `params`."""
    return {
        k: copy.deepcopy(v)
        for k, v in (params or {}).items()
        if not k.startswith("_") and k not in PROTECTED_AIRFLOW_TASK_ATTRS
    }


@dataclasses.dataclass(frozen=True, slots=True)
class RuntimePipelineContext:
    """Action-free pipeline metadata attached only to dynamic tasks."""

    defaults: Any
    metadata: Any
    parameters: Any = None
    dynamicBindings: dict[str, str] | None = None
    v1_defaults_bytes: bytes | None = None
    # `event_trigger.parameters` of the pipeline: parameter name -> expression.
    eventTriggerParameters: dict[str, str] | None = None


def _read_trigger_expressions(pipeline_model: Any) -> dict[str, str]:
    """Reads the `event_trigger.parameters` expressions of a pipeline model.

    Returns:
        Each parameter name with its expression, for example
        `{"region": "${ events.sales_order.attributes.region }"}`.
    """
    expressions: dict[str, str] = {}
    for trigger in getattr(pipeline_model, "triggers", None) or ():
        # Other kinds of trigger have no `parameters` and are skipped.
        trigger_expressions = getattr(trigger, "parameters", None)
        if isinstance(trigger_expressions, Mapping):
            expressions.update(trigger_expressions)
    return expressions


def build_runtime_pipeline_context(pipeline: Any) -> RuntimePipelineContext:
    """Extracts lightweight pipeline metadata without `actions` or `triggers`."""
    if isinstance(pipeline, RuntimePipelineContext):
        return pipeline
    return RuntimePipelineContext(
        defaults=getattr(pipeline, "defaults", None),
        metadata=getattr(pipeline, "metadata", None),
        parameters=getattr(pipeline, "parameters", None),
        dynamicBindings=getattr(pipeline, "dynamicBindings", None),
        v1_defaults_bytes=getattr(pipeline, "v1_defaults_bytes", None)
        or getattr(pipeline, "_v1_defaults_bytes", None),
        eventTriggerParameters=_read_trigger_expressions(pipeline) or None,
    )


def _get_asset_event_field(asset_event: Any, field_name: str) -> Any:
    """Reads a field of an asset event given as an object or as a mapping."""
    if isinstance(asset_event, Mapping):
        return asset_event.get(field_name)
    return getattr(asset_event, field_name, None)


def _event_sort_key(event: Any) -> float:
    ts = _get_asset_event_field(event, "timestamp")
    if isinstance(ts, datetime.datetime):
        return ts.timestamp()
    return float(ts) if isinstance(ts, (int, float)) else 0.0


def _read_triggering_asset_events(
    context: Mapping[str, Any], dag_run: Any = None
) -> list[tuple[Any, list[Any]]]:
    """Reads the asset events that started the run from the task context.

    An asset event is one of two kinds:

    - Pushed (internal): created by a task or through the Airflow API. Its
      `extra` holds parameter values, read by `_extract_asset_event_params`.
    - Trigger (external): created when a trigger fires, here on a Pub/Sub
      message, which `_read_triggering_pubsub_messages` reads from `extra`.

    Returns:
        One `(asset, events)` pair for each asset that has events, for
        example `[(Asset("op://my-dag/sales_order"), [event_1, event_2])]`.
        Empty when the run was not started by an asset event.
    """
    run_type = ""
    try:
        raw_run_type = getattr(dag_run, "run_type", None)
        run_type = str(
            getattr(raw_run_type, "value", raw_run_type) or ""
        ).lower()
        # A manual or scheduled run has no triggering events.
        if run_type and "asset" not in run_type and "dataset" not in run_type:
            return []
        # Airflow 3 calls them asset events, Airflow 2 dataset events.
        raw_events = context.get("triggering_asset_events")
        if not raw_events:
            raw_events = context.get("triggering_dataset_events")
        if not isinstance(raw_events, Mapping):
            return []
        return [
            (asset, list(asset_events))
            for asset, asset_events in raw_events.items()
            if asset_events
        ]
    except Exception as err:  # pylint: disable=broad-exception-caught
        # Airflow can load the events lazily, and that loading can fail. It
        # is only an error when the run is known to come from an asset event.
        if run_type:
            raise
        logger.warning(
            "Could not read triggering asset/dataset events: %s", err
        )
        return []


def _extract_asset_event_params(
    context: Mapping[str, Any], dag_run: Any = None
) -> dict[str, Any]:
    """Reads the parameter values of pushed (internal) asset events."""
    events = itertools.chain.from_iterable(
        asset_events
        for _, asset_events in _read_triggering_asset_events(context, dag_run)
    )
    extracted: dict[str, Any] = {}
    for event in sorted(events, key=_event_sort_key):
        extra = _get_asset_event_field(event, "extra")
        if isinstance(extra, Mapping):
            # Pushed (internal) event: the values are under "params" or
            # directly in `extra`. A trigger (external) event, `{"from_trigger":
            # True, "payload": ...}`, is skipped: it holds a message, which is
            # only read through `event_trigger.parameters`.
            payload = extra.get("params")
            if isinstance(payload, Mapping):
                extracted.update(payload)
            elif not extra.get("from_trigger"):
                extracted.update(extra)
    return extracted


# ---------------------------------------------------------------------------
# Event trigger parameters: trigger (external) asset events
#
# A Pub/Sub trigger starts a run with an asset event whose `extra` is
# `{"from_trigger": True, "payload": {"status": "success", "message": [...]}}`.
# Each item of "message" is a pulled message: `{"ack_id": ..., "message":
# {"data": <base64>, "attributes": {...}, "message_id": ..., ...}}`.
# `_read_triggering_pubsub_messages` turns it into the `events` namespace that
# `event_trigger.parameters` expressions read in `_resolve_parameters`.
# ---------------------------------------------------------------------------


def _get_event_name(asset: Any) -> str | None:
    """Returns the name under which the events of an asset are exposed.

    Event trigger assets are named `op://<dag_id>/<event>`: only `<event>` is
    kept, as CEL expressions reference `events.<event>`. Any other asset
    keeps its own name. Returns None when the asset has no name.
    """
    if isinstance(asset, str):
        asset_name = asset
    else:
        asset_name = getattr(asset, "name", None)
    if not isinstance(asset_name, str):
        return None
    if asset_name.startswith("op://") and "/" in asset_name[5:]:
        # "op://my-dag/sales_order" -> "sales_order"
        asset_name = asset_name.rsplit("/", 1)[-1]
    return asset_name or None


_PUBSUB_MESSAGE_FIELDS = frozenset(
    {"data", "attributes", "message_id", "publish_time", "ordering_key"}
)


def _decode_base64_text(value: str) -> str | None:
    """Returns the base64-decoded text of `value`, or None if it is not text.

    Ordinary text can happen to be valid base64. The decoded bytes are
    therefore only accepted when they form readable text.
    """
    try:
        decoded = base64.b64decode(value, validate=True).decode("utf-8")
    except (binascii.Error, ValueError, UnicodeDecodeError):
        return None
    if all(char.isprintable() or char in "\r\n\t" for char in decoded):
        return decoded
    return None


def _get_trigger_payload(asset_event: Any) -> Mapping[str, Any] | None:
    """Returns what the trigger emitted for an asset event, if it is readable.

    Asset watchers store it under `extra["payload"]`. An `extra` without that
    key is read as the payload itself.
    """
    extra = _get_asset_event_field(asset_event, "extra")
    if not isinstance(extra, Mapping):
        return None
    payload = extra.get("payload", extra)
    return payload if isinstance(payload, Mapping) else None


def _get_last_pubsub_message(
    payload: Mapping[str, Any],
) -> tuple[Mapping[str, Any], bool] | None:
    """Picks the last Pub/Sub message of a trigger payload.

    Pulled messages are not sorted: the last one of the batch is used, which
    is not necessarily the most recently published.

    Returns:
        The message and whether it was wrapped as a `ReceivedMessage`
        (`{"ack_id": ..., "message": {...}}`), or None when the payload holds
        no Pub/Sub message.
    """
    # The trigger emits the pulled messages as a list under "message".
    entry: Any = payload.get("message", payload)
    if isinstance(entry, (list, tuple)):
        if not entry:
            return None
        # Several messages can be pulled at once: the last one is used.
        entry = entry[-1]
    if not isinstance(entry, Mapping):
        return None

    # A pulled message is wrapped: the message itself is one level down.
    is_received_message = "ack_id" in entry and isinstance(
        entry.get("message"), Mapping
    )
    message = entry["message"] if is_received_message else entry
    # Anything without a single Pub/Sub field is not a message.
    if not any(field in message for field in _PUBSUB_MESSAGE_FIELDS):
        return None
    return message, is_received_message


def _read_message_body(
    message: Mapping[str, Any], is_received_message: bool
) -> tuple[str, Any]:
    """Returns the message body as text and, if it is JSON, its parsed value.

    Base64 is decoded at most once. The body of a `ReceivedMessage` is base64,
    so it is decoded up front. Any other text body is only decoded as a
    fallback, when it does not parse as JSON but its decoded form does.
    The parsed value is None when the body is not JSON.
    """
    raw_data = message.get("data", "")
    is_string = isinstance(raw_data, str)

    # 1. Read the body as text.
    if isinstance(raw_data, bytes):
        body_text = raw_data.decode("utf-8", errors="replace")
    elif is_string:
        body_text = raw_data
    else:
        body_text = "" if raw_data is None else str(raw_data)

    # 2. Undo the base64 encoding of a pulled message.
    if is_string and is_received_message:
        decoded_text = _decode_base64_text(body_text)
        if decoded_text is not None:
            body_text = decoded_text

    # 3. Parse the body as JSON. A message that already has a `json` field
    # keeps it.
    if isinstance(message.get("json"), Mapping):
        return body_text, dict(message["json"])
    if not body_text:
        return body_text, None
    try:
        return body_text, json.loads(body_text)
    except json.JSONDecodeError:
        pass

    # 4. A message that was not pulled may still be base64. Its decoded body
    # is used, but only when that one is JSON.
    if is_string and not is_received_message:
        decoded_text = _decode_base64_text(body_text)
        if decoded_text is not None:
            try:
                return decoded_text, json.loads(decoded_text)
            except json.JSONDecodeError:
                pass
    return body_text, None


def _extract_pubsub_message_fields(asset_event: Any) -> dict[str, Any] | None:
    """Converts a Pub/Sub trigger asset event into the `events.<name>` fields.

    The fields are `data` (body as text), `json` (parsed body, only when it
    is JSON), `attributes`, `message_id`, `publish_time` and `ordering_key`,
    taken from the last pulled message of the event.

    Returns:
        The fields, or None when the event carries no usable Pub/Sub message.

    Raises:
        RuntimeError: If the trigger reported a failed pull instead of
            messages.
    """
    payload = _get_trigger_payload(asset_event)
    if payload is None:
        return None
    # A failed pull fails the task. Running with default parameters instead
    # would hide the problem.
    if payload.get("status") == "error":
        error_detail = str(payload.get("message") or "unknown error")[:100]
        raise RuntimeError(f"Pub/Sub trigger event failed: {error_detail}")
    last_message = _get_last_pubsub_message(payload)
    if last_message is None:
        return None
    message, is_received_message = last_message

    body_text, body_json = _read_message_body(message, is_received_message)
    raw_attributes = message.get("attributes")
    message_fields: dict[str, Any] = {
        "data": body_text,
        "attributes": (
            {str(key): str(value) for key, value in raw_attributes.items()}
            if isinstance(raw_attributes, Mapping)
            else {}
        ),
        "message_id": str(message.get("message_id") or ""),
        "publish_time": str(message.get("publish_time") or ""),
        "ordering_key": str(message.get("ordering_key") or ""),
    }
    if body_json is not None:
        message_fields["json"] = body_json
    return message_fields


def _read_triggering_pubsub_messages(
    context: Mapping[str, Any], dag_run: Any = None
) -> dict[str, dict[str, Any]]:
    """Returns the Pub/Sub message that started the run, keyed by event name.

    `event_trigger.parameters` expressions read this result as `events`. The
    fields of a message are listed in `_extract_pubsub_message_fields`.

    Returns:
        `{"<event name>": <message fields>}`. When several asset events
        started the run, the latest one is used. Empty when no message
        started the run, for example on a manual run.
    """
    messages_by_event: dict[str, dict[str, Any]] = {}
    for asset, asset_events in _read_triggering_asset_events(context, dag_run):
        event_name = _get_event_name(asset)
        if event_name is None:
            continue
        # Several events of one asset can start the same run: use the latest.
        latest_asset_event = sorted(asset_events, key=_event_sort_key)[-1]
        message_fields = _extract_pubsub_message_fields(latest_asset_event)
        if message_fields is not None:
            messages_by_event[event_name] = message_fields
    return messages_by_event


def _resolve_output_task_id(dag: Any, action_name: str) -> str:
    """Maps a TaskGroup action name to the inner task that pushes XCom output."""
    task_dict = getattr(dag, "task_dict", None)
    if isinstance(task_dict, Mapping) and action_name not in task_dict:
        for suffix in ("submit_job", "sensor"):
            candidate = f"{action_name}.{action_name}_{suffix}"
            if candidate in task_dict:
                return candidate
    return action_name


def _coerce_param(name: str, value: Any, param_type: str) -> Any:
    if (
        value is None
        or not isinstance(value, _PARAM_TYPES[param_type])
        or (param_type == "number" and not dict_utils.is_finite_number(value))
    ):
        raise TypeError(
            f"Parameter '{name}' expected {param_type}, "
            f"got {type(value).__name__}."
        )
    if param_type == "array":
        if not all(
            isinstance(x, (str, bool)) or dict_utils.is_finite_number(x)
            for x in value
        ):
            raise TypeError(
                f"Parameter '{name}' array items must be non-null primitives."
            )
        value = list(value)
    return dict_utils.normalize_proto_json(value)


def _resolve_parameters(
    pipeline_model: Any, context: Mapping[str, Any], dag_run: Any
) -> dict[str, Any]:
    """Resolves the value of every pipeline parameter for the running task.

    Values are applied in this order, each one overriding the previous:

    1. The declared default.
    2. Airflow `params`.
    3. Parameter values of pushed (internal) asset events.
    4. The run config (`dag_run.conf`).
    5. `event_trigger.parameters`, computed from the trigger (external) asset
       event when a Pub/Sub message started the run.
    """
    raw_params = getattr(pipeline_model, "parameters", None)
    model_params = raw_params if isinstance(raw_params, Mapping) else {}
    # Only parameters declared under `parameters` exist. Values for any other
    # name are ignored.
    if pipeline_model is not None and not model_params:
        return {}

    # 1. Defaults.
    resolved = {name: param.default for name, param in model_params.items()}

    # 2. to 4. Each source overrides the previous one.
    for source in (
        context.get("params"),
        _extract_asset_event_params(context, dag_run),
        getattr(dag_run, "conf", None),
    ):
        if not isinstance(source, Mapping):
            continue
        for key, raw_val in source.items():
            if pipeline_model is None or key in model_params:
                val = (
                    raw_val.resolve()
                    if hasattr(raw_val, "resolve")
                    else raw_val
                )
                param_model = model_params.get(key)
                resolved[key] = (
                    _coerce_param(key, val, param_model.type)
                    if param_model is not None
                    else val
                )

    # 5. Values computed from the Pub/Sub message that started the run. They
    # come last, so the message wins over everything above. The expressions
    # were copied into the `RuntimePipelineContext` when the DAG was parsed.
    event_parameter_expressions = getattr(
        pipeline_model, "eventTriggerParameters", None
    )
    if not event_parameter_expressions:
        return resolved
    messages_by_event = _read_triggering_pubsub_messages(context, dag_run)
    if not messages_by_event:
        # No message, for example on a manual run: keep the values found so
        # far.
        return resolved
    # Expressions only read the messages, as `events`. The activation is built
    # once: converting the messages to CEL values is the expensive part and is
    # the same for every parameter.
    activation = cel_evaluator.build_event_cel_activation(messages_by_event)
    for parameter_name, expression in event_parameter_expressions.items():
        # Validation requires every event trigger parameter to be declared.
        # An undeclared one is ignored, like in the sources above.
        declared_parameter = model_params.get(parameter_name)
        if declared_parameter is None:
            continue
        value = cel_evaluator.evaluate_with_activation(expression, activation)
        # The value must match the declared type of the parameter.
        resolved[parameter_name] = _coerce_param(
            parameter_name, value, declared_parameter.type
        )
    return resolved


_RUN_IF_BINDING_KEYS = frozenset({"run_if", "runIf"})


def get_run_if_expr(action_model: Any) -> str | None:
    """Returns the CEL `run_if` expression from `action_model` or its bindings."""
    direct_run_if = getattr(action_model, "run_if", None)
    if isinstance(direct_run_if, str) and direct_run_if:
        return direct_run_if
    dynamic_bindings = getattr(action_model, "dynamic_bindings", None)
    if isinstance(dynamic_bindings, Mapping):
        for key in ("run_if", "runIf"):
            bound_expr = dynamic_bindings.get(key)
            if isinstance(bound_expr, str) and bound_expr:
                return bound_expr
    return None


def referenced_output_actions(
    action_model: Any, *, include_run_if: bool = True
) -> set[str]:
    """Returns upstream action names referenced via `outputs.*` in CEL."""
    cel_expressions: list[str] = []
    if include_run_if:
        run_if_expr = get_run_if_expr(action_model)
        if run_if_expr:
            cel_expressions.append(run_if_expr)
    dynamic_bindings = getattr(action_model, "dynamic_bindings", None)
    if isinstance(dynamic_bindings, Mapping):
        cel_expressions.extend(
            cel_expr
            for binding_key, cel_expr in dynamic_bindings.items()
            if binding_key not in _RUN_IF_BINDING_KEYS
            and isinstance(cel_expr, str)
            and cel_expr
        )

    referenced: set[str] = set()
    for cel_expr in cel_expressions:
        try:
            referenced.update(
                cel_utils.validate_and_analyze_cel(
                    cel_expr, warn=False
                ).output_actions
            )
        except ValueError:
            return set(getattr(action_model, "depends_on", None) or ())
    return referenced


def build_cel_eval_context(
    operator: Any, context: Mapping[str, Any], *, pipeline_model: Any = None
) -> dict[str, Any]:
    """Constructs the `{parameters, run, outputs}` activation context."""
    pipeline_model = pipeline_model or getattr(
        operator, "_op_pipeline_model", None
    )
    action_model = getattr(operator, "_op_action_model", None)
    dag = getattr(operator, "dag", None) or context.get("dag")
    dag_run = context.get("dag_run")
    resolved_params = _resolve_parameters(pipeline_model, context, dag_run)

    date_candidates = (
        context.get("logical_date"),
        context.get("execution_date"),
        getattr(dag_run, "logical_date", None),
        getattr(dag_run, "execution_date", None),
        getattr(dag_run, "run_after", None),
        getattr(dag_run, "start_date", None),
    )
    trigger_dt = next(
        (
            candidate
            for candidate in date_candidates
            if isinstance(candidate, datetime.datetime)
        ),
        datetime.datetime.now(datetime.UTC),
    )
    trigger_dt_utc = (
        trigger_dt.replace(tzinfo=datetime.UTC)
        if trigger_dt.tzinfo is None
        else trigger_dt.astimezone(datetime.UTC)
    )

    run_id = (
        context.get("run_id")
        or getattr(dag_run, "run_id", None)
        or "unknown_run"
    )
    outputs_by_action: dict[str, Any] = {}
    task_instance = context.get("ti") or context.get("task_instance")
    depends_on = getattr(action_model, "depends_on", None)
    if callable(getattr(task_instance, "xcom_pull", None)) and isinstance(
        depends_on, (list, tuple, set)
    ):
        referenced_dependencies = set(depends_on) & referenced_output_actions(
            action_model,
            include_run_if=getattr(operator, "_op_is_entry_task", True),
        )
        for upstream_name in referenced_dependencies:
            unpacked = harvester.unpack_output_envelope(
                task_instance.xcom_pull(
                    task_ids=_resolve_output_task_id(dag, upstream_name),
                    key="return_value",
                )
            )
            if unpacked is not None:
                outputs_by_action[upstream_name] = unpacked

    return {
        "parameters": resolved_params,
        "run": {
            "id": str(run_id),
            "trigger_time": trigger_dt_utc.isoformat().replace("+00:00", "Z"),
            "trigger_date": trigger_dt_utc.strftime("%Y-%m-%d"),
        },
        "outputs": outputs_by_action,
    }


def _same_value(first: Any, second: Any) -> bool:
    return type(first) is type(second) and first == second


def merge_rendered(current: Any, base: Any, resolved: Any) -> Any:
    """Preserves Jinja-rendered leaves in `current` where `base` is unchanged."""
    if isinstance(base, str) and base and _same_value(base, resolved):
        return copy.deepcopy(current)
    if (
        isinstance(current, Mapping)
        and isinstance(base, Mapping)
        and isinstance(resolved, Mapping)
    ):
        merged: dict[Any, Any] = {}
        for key, current_val in current.items():
            if key not in base:
                merged[key] = copy.deepcopy(current_val)
            elif key in resolved:
                merged[key] = merge_rendered(
                    current_val, base[key], resolved[key]
                )
        for key, resolved_val in resolved.items():
            if key not in merged:
                merged[key] = copy.deepcopy(resolved_val)
        return merged
    if (
        isinstance(current, list)
        and isinstance(base, list)
        and isinstance(resolved, list)
        and len(current) == len(base) == len(resolved)
    ):
        return [
            merge_rendered(cur_item, base_item, res_item)
            for cur_item, base_item, res_item in zip(current, base, resolved)
        ]
    return copy.deepcopy(resolved)


def sync_operator_kwargs(
    operator: Any,
    base_kwargs: Mapping[str, Any],
    resolved_kwargs: Mapping[str, Any],
) -> None:
    """Updates `operator` with changed fields while preserving rendered leaves."""
    for attr_name, resolved_val in resolved_kwargs.items():
        base_val = base_kwargs.get(attr_name)
        if not _same_value(base_val, resolved_val):
            current_val = getattr(operator, attr_name, None)
            setattr(
                operator,
                attr_name,
                merge_rendered(current_val, base_val, resolved_val),
            )


def _resolve_onto_proto(
    proto_message: Any,
    bindings: list[tuple[str, str]],
    activation: Mapping[str, Any],
) -> list[tuple[str, Any]]:
    """Evaluates `bindings` onto `proto_message` and validates modified fields."""
    if proto_message is None or not bindings:
        return []
    resolved: list[tuple[str, Any]] = []
    for raw_path, cel_expr in bindings:
        canonical_path = PipelineValidator.resolve_binding_target(
            proto_message.DESCRIPTOR, raw_path
        )[1]
        resolved_value = cel_evaluator.evaluate_with_activation(
            cel_expr, activation
        )
        dict_utils.set_proto_path(proto_message, canonical_path, resolved_value)
        resolved.append((canonical_path, resolved_value))
    for canonical_path, _ in resolved:
        PipelineValidator.validate_bound_path(proto_message, canonical_path)
    return resolved


def _str_bindings(
    source: Any, prefix: str = "", attr_name: str = "dynamic_bindings"
) -> list[tuple[str, str]]:
    raw_bindings = getattr(source, attr_name, None)
    if not isinstance(raw_bindings, Mapping):
        return []
    return [
        (key, cel_expr)
        for key, cel_expr in raw_bindings.items()
        if isinstance(key, str)
        and key not in _RUN_IF_BINDING_KEYS
        and key.startswith(prefix)
        and isinstance(cel_expr, str)
    ]


def _consumes_gcp_defaults(action_model: Any) -> bool:
    if isinstance(action_model, _GCP_ACTION_TYPES):
        return True
    if (
        isinstance(action_model, DataformActionModel)
        and action_model.execution_mode == "service"
    ):
        return True
    if isinstance(action_model, DBTActionModel):
        kc = action_model.knowledge_catalog
        if kc is not None and not (kc.project_id and kc.location):
            return True
        lineage = action_model.lineage
        if lineage and lineage.enabled and not lineage.config_path:
            return lineage.resolved_transport_type == "gcplineage" and not (
                lineage.project_id and lineage.location
            )
    return False


def _applicable_defaults_bindings(
    pipeline_model: Any, action_model: Any
) -> list[tuple[str, str]]:
    """Filters `defaults.*` bindings to those actually used by `action_model`."""
    if not _consumes_gcp_defaults(action_model):
        return []
    return [
        (key, expr)
        for key, expr in _str_bindings(
            pipeline_model, "defaults.", attr_name="dynamicBindings"
        )
        if key
        in ("defaults.project_id", "defaults.projectId", "defaults.location")
    ]


def has_applicable_bindings(pipeline_model: Any, action_model: Any) -> bool:
    """Returns True if `action_model` has dynamic bindings to apply at runtime."""
    return bool(
        _str_bindings(action_model)
        or _applicable_defaults_bindings(pipeline_model, action_model)
    )


def _build_runtime_file_manager(operator: Any) -> file_manager.FileManager:
    dag = getattr(operator, "dag", None)
    searchpath = getattr(dag, "template_searchpath", None)
    if isinstance(searchpath, str):
        data_root = searchpath or None
    elif isinstance(searchpath, Iterable):
        data_root = next(iter(searchpath), None)
    else:
        data_root = None
    doc_md = getattr(dag, "doc_md", None)
    if isinstance(doc_md, str) and doc_md:
        try:
            meta = json.loads(doc_md)
        except ValueError:
            meta = {}
        if isinstance(meta, Mapping) and all(
            meta.get(k) for k in ("op_bundle", "op_version", "op_pipeline")
        ):
            return versioned_file_manager.VersionedFileManager(
                pipeline_id=str(meta["op_pipeline"]),
                current_version=str(meta["op_version"]),
                bundle_id=str(meta["op_bundle"]),
                local_data_root=data_root or "/data",
            )
    return file_manager.FileManager(data_root=data_root)


def _deserialize_defaults_proto(
    pipeline_model: Any,
) -> v1_pipeline_protos.Defaults:
    defaults_proto_bytes = getattr(
        pipeline_model, "v1_defaults_bytes", None
    ) or getattr(pipeline_model, "_v1_defaults_bytes", None)
    if isinstance(defaults_proto_bytes, bytes):
        return v1_pipeline_protos.Defaults.FromString(defaults_proto_bytes)
    cloud_defaults = pipeline_model.defaults.cloudDefault
    return v1_pipeline_protos.Defaults(
        project_id=cloud_defaults.project, location=cloud_defaults.region
    )


def _sync_resolved_kwargs_to_operator(
    operator: Any,
    *,
    base_action: Any,
    resolved_action: Any,
    base_defaults: Any,
    resolved_defaults: Any,
    task_role: str,
    action_paths: set[str],
    default_paths: set[str],
    run_id: str,
) -> None:
    kwargs_builder = (
        getattr(operator, "_op_kwargs_builder", None) or _default_kwargs_builder
    )
    if not callable(kwargs_builder):
        logger.warning(
            "No operator kwargs builder registered for task '%s'; "
            "resolved dynamic bindings were not applied to operator attributes.",
            getattr(operator, "task_id", getattr(base_action, "name", "")),
        )
        return

    shared_context = {
        "task_role": task_role,
        "action_paths": action_paths,
        "all_paths": default_paths | action_paths,
        "run_id": run_id,
        "base_action": base_action,
    }
    base_kwargs = kwargs_builder(
        operator,
        base_action,
        base_defaults,
        is_resolved=False,
        **shared_context,
    )
    resolved_kwargs = kwargs_builder(
        operator,
        resolved_action,
        resolved_defaults,
        is_resolved=True,
        **shared_context,
    )
    sync_operator_kwargs(operator, base_kwargs, resolved_kwargs)


def apply_dynamic_bindings(
    operator: Any,
    eval_ctx: Mapping[str, Any],
    *,
    activation: Mapping[str, Any] | None = None,
) -> None:
    """Evaluates dynamic bindings, reconverts models, and syncs `operator`."""
    pipeline_model = getattr(operator, "_op_pipeline_model", None)
    base_action = getattr(operator, "_op_base_action_model", None) or getattr(
        operator, "_op_action_model", None
    )
    task_role = getattr(operator, "_op_task_role", TASK_ROLE_MAIN)
    defaults_bindings = _applicable_defaults_bindings(
        pipeline_model, base_action
    )
    action_bindings = _str_bindings(base_action)
    if not defaults_bindings and not action_bindings:
        return

    action_proto_bytes = getattr(base_action, "_v1_action_bytes", None)
    if not isinstance(action_proto_bytes, bytes) or pipeline_model is None:
        return

    if getattr(operator, "_op_base_action_model", None) is None:
        operator._op_base_action_model = base_action

    base_defaults = pipeline_model.defaults
    v1_defaults = _deserialize_defaults_proto(pipeline_model)
    if activation is None:
        activation = cel_evaluator.build_cel_activation(eval_ctx)

    stripped_default_bindings = [
        (binding_path.removeprefix("defaults."), cel_expr)
        for binding_path, cel_expr in defaults_bindings
    ]
    resolved_default_entries = _resolve_onto_proto(
        v1_defaults, stripped_default_bindings, activation
    )
    default_paths = {f"defaults.{path}" for path, _ in resolved_default_entries}

    v1_action = v1_pipeline_protos.Action.FromString(action_proto_bytes)
    action_oneof = v1_action.WhichOneof("action")
    action_body_proto = (
        getattr(v1_action, action_oneof) if action_oneof else None
    )
    resolved_action_entries = _resolve_onto_proto(
        action_body_proto, action_bindings, activation
    )
    action_paths = {path for path, _ in resolved_action_entries}

    converter = v1_model_converter.ConverterV1ToInternal(
        _build_runtime_file_manager(operator)
    )
    resolved_defaults = (
        converter.convert_defaults(v1_defaults)
        if defaults_bindings
        else base_defaults
    )
    resolved_action = converter.reconvert_action(
        v1_action,
        v1_defaults,
        base_action,
        pipeline_model.metadata.tags,
        bound_paths=action_paths,
    )

    _sync_resolved_kwargs_to_operator(
        operator,
        base_action=base_action,
        resolved_action=resolved_action,
        base_defaults=base_defaults,
        resolved_defaults=resolved_defaults,
        task_role=task_role,
        action_paths=action_paths,
        default_paths=default_paths,
        run_id=str(eval_ctx["run"]["id"]),
    )

    if isinstance(
        resolved_action, (PythonScriptActionModel, PythonVirtualenvActionModel)
    ):
        operator_kwargs = getattr(operator, "op_kwargs", None)
        if isinstance(operator_kwargs, Mapping):
            resolved_action.config.op_kwargs = dict(operator_kwargs)

    operator.__dict__.pop("hook", None)
    operator._op_action_model = resolved_action
    operator._op_resolved_defaults = resolved_defaults


def _is_deferred_resume(context: Any) -> bool:
    if not isinstance(context, Mapping):
        return False
    task_instance = context.get("ti") or context.get("task_instance")
    if task_instance is None:
        return False
    server_ti_context = getattr(task_instance, "_ti_context_from_server", None)
    return any(
        isinstance(method, str) and bool(method)
        for method in (
            getattr(task_instance, "next_method", None),
            getattr(server_ti_context, "next_method", None),
        )
    )


def _push_failure_output(operator: Any, context: Any) -> None:
    task_instance = (
        context.get("ti") or context.get("task_instance")
        if isinstance(context, Mapping)
        else None
    )
    xcom_push = getattr(task_instance, "xcom_push", None)
    if not callable(xcom_push):
        return
    try:
        xcom_push(
            key="return_value",
            value=harvester.extract_and_pack_output(
                operator, context, None, failed=True
            ),
        )
    except Exception as push_err:  # pylint: disable=broad-exception-caught
        logger.warning(
            "Failed to push failure metadata XCom for '%s': %s",
            getattr(operator, "task_id", ""),
            push_err,
        )


def _get_mapping_or_attr(container: Any, key: str) -> Any:
    """Returns ``container[key]`` for mappings or ``getattr`` otherwise."""
    match container:
        case None:
            return None

        case Mapping():
            return container.get(key)

        case _:
            return getattr(container, key, None)


def _extract_dataproc_sql_variables(
    operator: Any,
) -> Mapping[Any, Any] | None:
    """Extracts Dataproc SQL variables from ``batch`` or ``job`` payloads."""
    for root_attr, sql_key, vars_key in (
        ("batch", "spark_sql_batch", "query_variables"),
        ("job", "spark_sql_job", "script_variables"),
    ):
        sql_cfg = _get_mapping_or_attr(
            getattr(operator, root_attr, None), sql_key
        )
        variables = _get_mapping_or_attr(sql_cfg, vars_key)
        if variables is None:
            continue

        if not isinstance(variables, Mapping):
            raise ValueError(
                f"Dataproc SQL {vars_key} must be a mapping, got "
                f"{type(variables).__name__}."
            )

        if variables:
            return variables

    return None


class RuntimeResolutionMixin:
    """Mixin for CEL evaluation, `run_if` skipping, and output harvesting."""

    _op_action_model: Any = None
    _op_pipeline_model: Any = None
    _op_task_role: str = TASK_ROLE_MAIN
    _op_is_entry_task: bool = True
    _op_is_output_task: bool = True
    _op_bindings_applied: bool = False

    def pre_execute(self, context: Any) -> None:
        """Evaluates `run_if` and applies dynamic bindings before execution."""
        action_model = getattr(self, "_op_action_model", None)
        pipeline_model = getattr(self, "_op_pipeline_model", None)
        if action_model is not None or pipeline_model is not None:
            run_if_expr = (
                get_run_if_expr(action_model)
                if getattr(self, "_op_is_entry_task", True)
                and not _is_deferred_resume(context)
                else None
            )
            has_run_if = isinstance(run_if_expr, str) and bool(run_if_expr)
            has_bindings = has_applicable_bindings(pipeline_model, action_model)
            if has_run_if or has_bindings:
                eval_ctx = build_cel_eval_context(self, context)
                activation = cel_evaluator.build_cel_activation(eval_ctx)
                if has_run_if:
                    should_run = cel_evaluator.evaluate_with_activation(
                        run_if_expr, activation
                    )
                    if not isinstance(should_run, bool):
                        raise TypeError(
                            f"Action '{getattr(action_model, 'name', '')}' "
                            f"run_if must evaluate to bool, "
                            f"got {type(should_run).__name__}."
                        )
                    if not should_run:
                        raise AirflowSkipException(
                            f"Action '{getattr(action_model, 'name', '')}' "
                            f"skipped: run_if ({run_if_expr!r}) "
                            "evaluated to False."
                        )
                if has_bindings:
                    apply_dynamic_bindings(
                        self, eval_ctx, activation=activation
                    )
                    self._op_bindings_applied = True
            harvester.inject_dataproc_output_uri(self, context)

        if (
            getattr(self, "_op_action_type", None) == ActionExecutionType.SQL
            and getattr(self, "_op_engine", None)
            == ActionExecutionEngine.BIGQUERY
        ):
            configuration = getattr(self, "configuration", None)
            if isinstance(configuration, Mapping) and isinstance(
                query_cfg := configuration.get("query"), Mapping
            ):
                dest = query_cfg.get("destinationTable")
                if isinstance(dest, Mapping):
                    validate_bq_destination_table_dict(dest)

            updated = interpolate_bq_query_params(configuration)
            if updated is not configuration:
                self.configuration = updated
                self.__dict__.pop("sql", None)
        elif (
            getattr(self, "_op_action_type", None) == ActionExecutionType.SQL
            and getattr(self, "_op_engine", None)
            == ActionExecutionEngine.DATAPROC
        ):
            variables = _extract_dataproc_sql_variables(self)
            if variables:
                validate_dataproc_sql_variables(
                    variables,
                    query=getattr(self, "query", None),
                )
        elif (
            getattr(self, "_op_action_type", None)
            == ActionExecutionType.DATAFORM_PIPELINE
            and getattr(self, "_op_engine", None) == ActionExecutionEngine.LOCAL
        ):
            validate_local_dataform_operator(self)

        super_pre_execute = getattr(super(), "pre_execute", None)
        if callable(super_pre_execute):
            super_pre_execute(context)

    def _run_and_harvest(self, context: Any, runner: Callable[[], Any]) -> Any:
        if getattr(self, "_op_in_harvest", False):
            return runner()
        has_output = getattr(
            self, "_op_action_model", None
        ) is not None and getattr(self, "_op_is_output_task", True)
        self._op_in_harvest = True
        try:
            raw_result = runner()
        except Exception as err:
            if has_output and not is_non_failure_signal(err):
                _push_failure_output(self, context)
            raise
        finally:
            self._op_in_harvest = False
        return (
            harvester.extract_and_pack_output(
                self, context, raw_result, failed=False
            )
            if has_output
            else raw_result
        )

    def execute(self, context: Any, **kwargs: Any) -> Any:
        """Executes operator and wraps output in `{value, metadata}`."""
        super_execute = super().execute  # type: ignore[misc]
        return self._run_and_harvest(
            context, lambda: super_execute(context, **kwargs)
        )

    def resume_execution(
        self,
        next_method: str,
        next_kwargs: dict[str, Any] | None,
        context: Any,
    ) -> Any:
        """Restores bindings on resumed worker and harvests deferred output."""
        action_model = getattr(self, "_op_action_model", None)
        pipeline_model = getattr(self, "_op_pipeline_model", None)
        if not getattr(
            self, "_op_bindings_applied", False
        ) and has_applicable_bindings(pipeline_model, action_model):
            eval_ctx = build_cel_eval_context(self, context)
            apply_dynamic_bindings(self, eval_ctx)
        if action_model is not None or pipeline_model is not None:
            harvester.inject_dataproc_output_uri(self, context)
        super_resume_execution = super().resume_execution  # type: ignore[misc]
        return self._run_and_harvest(
            context,
            lambda: super_resume_execution(next_method, next_kwargs, context),
        )
