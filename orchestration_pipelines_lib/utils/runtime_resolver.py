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

import copy
import dataclasses
import datetime
import itertools
import json
import logging
import re
import unicodedata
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
from orchestration_pipelines_lib.utils.metrics import (
    ActionExecutionEngine,
    ActionExecutionType,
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

BQ_DEST_PART_NAMES = ("projectId", "datasetId", "tableId")
JINJA_BLOCK_DELIMITERS = (("{{", "}}"), ("{%", "%}"), ("{#", "#}"))
_JINJA_OPEN_TOKENS = tuple(open_tok for open_tok, _ in JINJA_BLOCK_DELIMITERS)

_SQL_PARAM_RE = re.compile(r"\$\{([a-zA-Z0-9_-]+)\}")
_MAX_BQ_IDENTIFIER_LENGTH = 1024
_BQ_PROJECT_ID_RE = re.compile(
    r"(?:[a-z0-9](?:[a-z0-9.-]{0,126}[a-z0-9])?:)?"
    r"[a-z][a-z0-9-]{4,28}[a-z0-9]|[0-9]{1,20}"
)
_BQ_DATASET_ID_RE = re.compile(r"[a-zA-Z0-9_]+")
_BQ_PARTITION_DECORATOR_RE = re.compile(r"-?[0-9]+|__NULL__|__UNPARTITIONED__")
_BQ_TABLE_UNICODE_PREFIXES = ("L", "M", "N")
_BQ_TABLE_UNICODE_CATEGORIES = frozenset({"Pc", "Pd", "Zs"})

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
    )


def _event_sort_key(event: Any) -> float:
    ts = getattr(event, "timestamp", None)
    if isinstance(ts, datetime.datetime):
        return ts.timestamp()
    return float(ts) if isinstance(ts, (int, float)) else 0.0


def _extract_asset_event_params(
    context: Mapping[str, Any], dag_run: Any = None
) -> dict[str, Any]:
    run_type = ""
    try:
        raw_run_type = getattr(dag_run, "run_type", None)
        run_type = str(
            getattr(raw_run_type, "value", raw_run_type) or ""
        ).lower()
        if run_type and "asset" not in run_type and "dataset" not in run_type:
            return {}
        raw_events = context.get("triggering_asset_events")
        if not raw_events:
            raw_events = context.get("triggering_dataset_events")
        if not isinstance(raw_events, Mapping):
            return {}
        events = list(
            itertools.chain.from_iterable(
                group for group in raw_events.values() if group
            )
        )
    except Exception as err:  # pylint: disable=broad-exception-caught
        if run_type:
            raise
        logger.warning(
            "Could not read triggering asset/dataset events: %s", err
        )
        return {}
    extracted: dict[str, Any] = {}
    for event in sorted(events, key=_event_sort_key):
        extra = getattr(event, "extra", None)
        if isinstance(extra, Mapping):
            payload = extra.get("params")
            extracted.update(payload if isinstance(payload, Mapping) else extra)
    return extracted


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
    raw_params = getattr(pipeline_model, "parameters", None)
    model_params = raw_params if isinstance(raw_params, Mapping) else {}
    if pipeline_model is not None and not model_params:
        return {}
    resolved = {name: param.default for name, param in model_params.items()}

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
    return (
        isinstance(action_model, _GCP_ACTION_TYPES)
        or (
            isinstance(action_model, DataformActionModel)
            and action_model.execution_mode == "service"
        )
        or (
            isinstance(action_model, DBTActionModel)
            and action_model.knowledge_catalog is not None
        )
    )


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


def _is_valid_bq_project_id(value: str) -> bool:
    """Checks whether ``value`` matches GCP project ID syntax."""
    return bool(_BQ_PROJECT_ID_RE.fullmatch(value))


def _is_valid_bq_dataset_id(value: str) -> bool:
    """Checks whether ``value`` matches BigQuery dataset ID syntax."""
    return len(value) <= _MAX_BQ_IDENTIFIER_LENGTH and bool(
        _BQ_DATASET_ID_RE.fullmatch(value)
    )


def _is_valid_bq_table_id(value: str) -> bool:
    """Checks whether ``value`` matches BigQuery table ID and partition syntax."""
    if not value or len(value.encode("utf-8")) > _MAX_BQ_IDENTIFIER_LENGTH:
        return False
    base_name, sep, decorator = value.partition("$")
    if sep and not _BQ_PARTITION_DECORATOR_RE.fullmatch(decorator):
        return False
    if not base_name or not base_name.strip():
        return False
    return all(
        (cat := unicodedata.category(ch))[0] in _BQ_TABLE_UNICODE_PREFIXES
        or cat in _BQ_TABLE_UNICODE_CATEGORIES
        for ch in base_name
    )


_BQ_DEST_PART_VALIDATORS: Mapping[str, Callable[[str], bool]] = {
    "projectId": _is_valid_bq_project_id,
    "datasetId": _is_valid_bq_dataset_id,
    "tableId": _is_valid_bq_table_id,
}


def _validate_bq_destination_part(name: str, value: Any) -> None:
    """Validates a single BigQuery ``destinationTable`` segment."""
    validator = _BQ_DEST_PART_VALIDATORS[name]
    if not isinstance(value, str) or not validator(value):
        raise ValueError(
            f"Invalid BigQuery destinationTable part '{name}': {value!r}."
        )


def validate_bq_destination_table_dict(
    dest: Mapping[str, Any], *, allow_jinja: bool = False
) -> None:
    """Validates BigQuery ``destinationTable`` mapping parts."""
    for name in BQ_DEST_PART_NAMES:
        value = dest.get(name)
        if (
            allow_jinja
            and isinstance(value, str)
            and any(tok in value for tok in _JINJA_OPEN_TOKENS)
        ):
            continue
        _validate_bq_destination_part(name, value)


def extract_bq_query_params(
    query_config: Mapping[str, Any],
) -> dict[str, Any]:
    """Extracts BigQuery query parameter values keyed by parameter name."""
    return {
        item["name"]: (
            pv.get("value")
            if isinstance(pv := item.get("parameterValue"), Mapping)
            else None
        )
        for item in (query_config.get("queryParameters") or ())
        if isinstance(item, Mapping) and isinstance(item.get("name"), str)
    }


def interpolate_bq_query_params(configuration: Any) -> Any:
    """Returns `configuration` with `${key}` placeholders replaced in SQL."""
    query_config = (
        configuration.get("query")
        if isinstance(configuration, Mapping)
        else None
    )
    if not isinstance(query_config, Mapping):
        return configuration
    query = query_config.get("query")
    if not isinstance(query, str) or "${" not in query:
        return configuration
    params = extract_bq_query_params(query_config)
    if not params:
        return configuration

    def _replace_placeholder(match: re.Match[str]) -> str:
        value = params.get(match.group(1))
        return str(value) if value is not None else match.group(0)

    rendered = _SQL_PARAM_RE.sub(_replace_placeholder, query)
    if rendered == query:
        return configuration
    new_query_config = {**query_config, "query": rendered}
    if rendered.strip().upper().startswith("CREATE"):
        new_query_config.pop("writeDisposition", None)
        new_query_config.pop("createDisposition", None)
    return {**configuration, "query": new_query_config}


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
