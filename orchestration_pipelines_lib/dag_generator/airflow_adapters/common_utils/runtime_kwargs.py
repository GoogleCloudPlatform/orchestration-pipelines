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
"""Shared operator payload builders and runtime kwargs resolution for CEL bindings."""

from __future__ import annotations

import copy
import dataclasses
import functools
import importlib.resources
import json
import os
import re
import shlex
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from kubernetes.client import models as k8s

from orchestration_pipelines_lib.internal_models.actions import (
    AIActionModel,
    AirflowActionModel,
    BqOperationActionModel,
    ComputeResourcesModel,
    DataformActionModel,
    DataIngestionActionModel,
    DataprocOperatorActionModel,
    DBTActionModel,
    DbtInvocationModel,
    DbtIsolatedExecutionModel,
    DbtLineageModel,
    OrchestrationPipelineActionModel,
    PythonScriptActionModel,
    PythonVirtualenvActionModel,
)
from orchestration_pipelines_lib.scripts import dbt_wrapper
from orchestration_pipelines_lib.utils.dict_utils import iso_to_timestamp_dict
from orchestration_pipelines_lib.utils.duration_utils import (
    duration_to_timedelta,
)
from orchestration_pipelines_lib.utils.runtime_resolver import (
    TASK_ROLE_CREATE_CLUSTER,
    TASK_ROLE_DELETE_CLUSTER,
    TASK_ROLE_DTS_SENSOR,
    filter_airflow_task_params,
    merge_rendered,
)
from orchestration_pipelines_lib.utils.sql_validator import (
    BQ_DEST_PART_NAMES,
    JINJA_BLOCK_DELIMITERS,
    extract_bq_query_params,
    validate_bq_destination_table_dict,
)

from . import dataproc_utils, gcs_utils

_NO_TIMEOUT_ROLES = frozenset(
    {
        TASK_ROLE_CREATE_CLUSTER,
        TASK_ROLE_DELETE_CLUSTER,
        TASK_ROLE_DTS_SENSOR,
    }
)


@dataclasses.dataclass(frozen=True, slots=True)
class RuntimeKwargsContext:
    """Context passed to per-action runtime kwargs builders."""

    operator: Any
    base_action: Any
    task_role: str
    action_paths: set[str]
    is_resolved: bool
    run_id: str


def _has_bound_prefix(paths: set[str], prefix: str) -> bool:
    return prefix in paths or any(
        path.startswith((f"{prefix}.", f"{prefix}[")) for path in paths
    )


def _align_map_order(
    base: Mapping[str, Any] | None, resolved: Mapping[str, Any] | None
) -> dict[str, Any]:
    """Aligns `resolved` key order with `base` so list projections stay aligned."""
    if not resolved:
        return {}
    ordered = {key: resolved[key] for key in (base or ()) if key in resolved}
    for key, val in resolved.items():
        if key not in ordered:
            ordered[key] = val
    return ordered


def build_local_dataform_cmd(
    labels: Mapping[str, Any] | None, params: Mapping[str, Any] | None
) -> str:
    """Builds the shell command executed by local Dataform Kubernetes pods."""
    command = (
        "gcloud storage cp --recursive $GCS_BUCKET_PATH/* . && "
        "dataform run --timeout=60s"
    )
    if labels:
        labels_str = ",".join(
            shlex.quote(f"{key}={val}") for key, val in labels.items()
        )
        command += f" --job-labels={labels_str}"
    if params:
        params_str = ",".join(
            shlex.quote(f"{key}={val}") for key, val in params.items()
        )
        command += f" --vars={params_str}"
    return command


def _parse_local_dataform_vars(command: str) -> dict[str, str]:
    """Extracts `--vars=k=v,...` tokens from a shell-quoted Dataform command."""
    for token in shlex.split(command):
        if token.startswith("--vars="):
            parsed_vars: dict[str, str] = {}
            for entry in token.removeprefix("--vars=").split(","):
                if "=" in entry:
                    key, _, value = entry.partition("=")
                    parsed_vars[key] = value
            return parsed_vars
    return {}


def _parse_pyspark_args(args: Sequence[Any]) -> dict[str, str]:
    parsed: dict[str, str] = {}
    for i in range(0, len(args) - 1, 2):
        flag = args[i]
        if isinstance(flag, str) and flag.startswith("--"):
            parsed[flag[2:]] = str(args[i + 1])
    return parsed


def _resolve_dbt_knowledge_catalog_config(
    action: DBTActionModel,
    defaults: Any = None,
    *,
    output_gcs_uri: str | None = None,
) -> dict[str, Any] | None:
    """Validates and resolves Knowledge Catalog config for a dbt action."""
    if not action.knowledge_catalog:
        return None

    catalog_config = action.knowledge_catalog
    if not catalog_config.entry_group:
        raise ValueError("Knowledge Catalog ingestion requires 'entry_group'.")
    raw_storage_uri = catalog_config.storage_uri
    if not raw_storage_uri:
        if output_gcs_uri:
            raw_storage_uri = f"{output_gcs_uri.rstrip('/')}/dataplex_metadata/"
        else:
            raise ValueError(
                "Knowledge Catalog ingestion requires 'storage_uri', "
                "'output_gcs_uri', or the GCS_BUCKET environment "
                "variable to be set."
            )

    if not raw_storage_uri.startswith("gs://"):
        raise ValueError(
            f"Invalid Knowledge Catalog storage_uri: {raw_storage_uri!r}"
        )
    remainder = raw_storage_uri.removeprefix("gs://").rstrip("/")
    bucket = remainder.split("/", 1)[0]
    if not bucket or any(ch.isspace() for ch in bucket):
        raise ValueError(
            f"Invalid Knowledge Catalog storage_uri: {raw_storage_uri!r}"
        )
    storage_uri = f"gs://{remainder}/"

    cloud_default = getattr(defaults, "cloudDefault", None)
    project_id = catalog_config.project_id or getattr(
        cloud_default, "project", ""
    )
    location = catalog_config.location or getattr(cloud_default, "region", "")

    return {
        "project_id": project_id,
        "location": location,
        "entry_group": catalog_config.entry_group,
        "storage_uri": storage_uri,
        "aspects_only": catalog_config.aspects_only,
        "skip_bigquery_link": catalog_config.skip_bigquery_link,
        "include_entry_links": catalog_config.include_entry_links,
        "async_mode": catalog_config.async_mode,
    }


def build_dbt_op_kwargs(
    action: DBTActionModel,
    defaults: Any = None,
    *,
    output_gcs_uri: str | None = None,
) -> dict[str, Any]:
    """Builds `op_kwargs` for `invoke_dbt` PythonOperator tasks."""
    op_kwargs: dict[str, Any] = {
        "project_dir": action.source.path,
        "profiles_dir": action.source.path,
    }
    if action.invocations:
        op_kwargs["invocations"] = [
            {f.name: getattr(inv, f.name) for f in dataclasses.fields(inv)}
            for inv in action.invocations
        ]
    if action.params:
        op_kwargs["params"] = dict(action.params)
    if output_gcs_uri:
        op_kwargs["output_gcs_uri"] = output_gcs_uri

    knowledge_catalog_config = _resolve_dbt_knowledge_catalog_config(
        action, defaults, output_gcs_uri=output_gcs_uri
    )
    if knowledge_catalog_config:
        op_kwargs["knowledge_catalog"] = knowledge_catalog_config
    return op_kwargs


DBT_KPO_RUNNER_CMDS = ("python3", "-c")
_DBT_KPO_VAR_KEY_RE = re.compile(r"^[A-Za-z0-9_]+$")
# Non-execution dbt commands run plain `dbt` even when OpenLineage is enabled
# to avoid unnecessary `dbt-ol` wrapper overhead.
_DBT_NON_LINEAGE_COMMANDS = frozenset({"deps", "compile", "run-operation"})


@functools.lru_cache(maxsize=1)
def _load_dbt_kpo_runner_script() -> str:
    """Loads the standalone dbt KPO runner script source."""
    return (
        importlib.resources.files("orchestration_pipelines_lib.scripts")
        .joinpath("dbt_kpo_runner.py")
        .read_text(encoding="utf-8")
    )


def _build_dbt_kpo_lineage_env_vars(
    lineage: DbtLineageModel | None,
    defaults: Any = None,
    *,
    default_namespace: str = "dbt",
) -> dict[str, str]:
    """Builds OpenLineage environment variables for a dbt KPO pod.

    Sets `OPENLINEAGE_DBT_LOGGING=WARNING` to reduce `dbt-ol` log verbosity.
    """
    if not lineage or not lineage.enabled:
        return {}

    env_vars: dict[str, str] = {
        "OPENLINEAGE_NAMESPACE": lineage.namespace or default_namespace,
        "OPENLINEAGE_DBT_LOGGING": "WARNING",
    }

    if lineage.config_path:
        env_vars["OPENLINEAGE_CONFIG"] = lineage.config_path
        return env_vars

    transport_type = lineage.resolved_transport_type
    env_vars["OPENLINEAGE__TRANSPORT__TYPE"] = transport_type

    if transport_type == "gcplineage":
        cloud_default = getattr(defaults, "cloudDefault", None)
        project_id = lineage.project_id or getattr(cloud_default, "project", "")
        location = lineage.location or getattr(cloud_default, "region", "")
        if project_id:
            env_vars["OPENLINEAGE__TRANSPORT__PROJECT_ID"] = project_id
        if location:
            env_vars["OPENLINEAGE__TRANSPORT__LOCATION"] = location
    elif transport_type == "http":
        if not lineage.url:
            raise ValueError("OpenLineage 'http' transport requires 'url'.")
        env_vars["OPENLINEAGE__TRANSPORT__URL"] = lineage.url
        if lineage.endpoint:
            env_vars["OPENLINEAGE__TRANSPORT__ENDPOINT"] = lineage.endpoint
    else:
        raise ValueError(
            f"Unsupported OpenLineage transport_type: {transport_type!r}"
        )

    return env_vars


def _dbt_kpo_var_env_name(inv_idx: int, key: str) -> str:
    """Returns a deterministic, K8s-safe env var name for a dbt `--vars` key."""
    if _DBT_KPO_VAR_KEY_RE.fullmatch(key):
        return f"DBT_INV_{inv_idx}_VAR_{key}"
    return f"DBT_INV_{inv_idx}_VARX_{key.encode('utf-8').hex()}"


def _extract_kpo_args_plan(
    inv_idx: int,
    raw_args: Mapping[str, Any],
    env_vars: dict[str, str],
) -> tuple[dict[str, Any], list[tuple[list[str | int], str]]]:
    """Extracts string leaves from dbt `--args` into env vars for Jinja safety."""
    patches: list[tuple[list[str | int], str]] = []

    def _walk(value: Any, path: list[str | int]) -> Any:
        if isinstance(value, str):
            env_key = f"DBT_INV_{inv_idx}_ARG_{len(patches)}"
            env_vars[env_key] = value
            patches.append((path, env_key))
            return None
        if isinstance(value, Mapping):
            return {k: _walk(v, [*path, k]) for k, v in value.items()}
        if isinstance(value, (list, tuple)):
            return [_walk(v, [*path, i]) for i, v in enumerate(value)]
        return value

    skeleton = _walk(raw_args, [])
    return skeleton, patches


def _build_dbt_kpo_invocation_args(
    invocation: DbtInvocationModel,
    executable: str = "dbt",
) -> list[str]:
    """Builds the argv list for a single dbt KPO invocation (excluding `--vars` and `--args`)."""
    inv_dict = {
        f.name: getattr(invocation, f.name)
        for f in dataclasses.fields(invocation)
    }
    cli_args = dbt_wrapper.build_cli_args(
        inv_dict,
        project_dir=".",
        profiles_dir=".",
        target_path="./target",
        log_path="./logs",
        split_selectors=True,
        include_vars=False,
        include_args=False,
    )
    return [executable, *cli_args]


def _build_dbt_kpo_knowledge_catalog_flags(
    knowledge_catalog_config: Mapping[str, Any],
) -> list[str]:
    """Builds CLI flags for `gcloud dataplex dbt metadata-jobs create`."""
    flags = ["--quiet"]
    if knowledge_catalog_config.get("aspects_only"):
        flags.append("--aspects-only")
    if knowledge_catalog_config.get("skip_bigquery_link"):
        flags.append("--skip-bigquery-link")
    if knowledge_catalog_config.get("include_entry_links") is False:
        flags.append("--no-include-entry-links")
    if knowledge_catalog_config.get("async_mode", True):
        flags.append("--async")
    return flags


def _extract_kpo_env_dict(env_vars: Any) -> dict[str, str]:
    """Extracts a `{name: value}` dict from KPO `env_vars`."""
    if isinstance(env_vars, Mapping):
        return {str(k): str(v) for k, v in env_vars.items() if v is not None}
    extracted: dict[str, str] = {}
    if isinstance(env_vars, Sequence) and not isinstance(
        env_vars, (str, bytes)
    ):
        for item in env_vars:
            if isinstance(item, Mapping):
                name = item.get("name")
                value = item.get("value")
            else:
                name = getattr(item, "name", None)
                value = getattr(item, "value", None)
            if isinstance(name, str) and value is not None:
                extracted[name] = str(value)
    return extracted


def build_k8s_container_resources(
    resources: ComputeResourcesModel | None,
) -> k8s.V1ResourceRequirements | None:
    """Builds Kubernetes V1ResourceRequirements from ComputeResourcesModel.

    Returns None when `resources` is None or neither `cpu` nor `memory` is set,
    leaving Pod resource requests and limits unset.
    """
    if not resources or (not resources.cpu and not resources.memory):
        return None
    from kubernetes.client import models as k8s

    res_map: dict[str, str] = {}
    if resources.cpu:
        res_map["cpu"] = resources.cpu
    if resources.memory:
        res_map["memory"] = resources.memory
    return k8s.V1ResourceRequirements(requests=res_map, limits=dict(res_map))


def build_dbt_kpo_env_and_args(
    action: DBTActionModel,
    defaults: Any = None,
    *,
    output_gcs_uri: str | None = None,
    default_namespace: str = "dbt",
) -> tuple[dict[str, str], list[str]]:
    """Builds `(env_vars, arguments)` for dbt `KubernetesPodOperator` tasks."""
    if not isinstance(action.source, DbtIsolatedExecutionModel):
        raise TypeError(
            "Expected DbtIsolatedExecutionModel for isolated "
            f"execution, got {type(action.source).__name__}."
        )
    knowledge_catalog_config = _resolve_dbt_knowledge_catalog_config(
        action, defaults, output_gcs_uri=output_gcs_uri
    )
    lineage_env_vars = _build_dbt_kpo_lineage_env_vars(
        action.lineage, defaults, default_namespace=default_namespace
    )
    use_openlineage = bool(action.lineage and action.lineage.enabled)

    env_vars: dict[str, str] = {
        "DBT_PROJECT_GCS_PATH": action.source.project_directory_path.rstrip(
            "/"
        ),
    }
    if output_gcs_uri:
        env_vars["DBT_OUTPUT_GCS_URI"] = f"{output_gcs_uri.rstrip('/')}/"
    if knowledge_catalog_config:
        env_vars["DBT_KC_STORAGE_URI"] = knowledge_catalog_config["storage_uri"]
        env_vars["DBT_KC_PROJECT_ID"] = knowledge_catalog_config["project_id"]
        env_vars["DBT_KC_LOCATION"] = knowledge_catalog_config["location"]
        env_vars["DBT_KC_ENTRY_GROUP"] = knowledge_catalog_config["entry_group"]
        env_vars["DBT_KC_FLAGS"] = json.dumps(
            _build_dbt_kpo_knowledge_catalog_flags(knowledge_catalog_config)
        )
    env_vars.update(lineage_env_vars)

    invocations = action.invocations or [DbtInvocationModel(command="run")]
    arguments: list[str] = [_load_dbt_kpo_runner_script()]
    plan: list[dict[str, Any]] = []
    for inv_idx, inv in enumerate(invocations):
        executable = (
            "dbt-ol"
            if use_openlineage and inv.command not in _DBT_NON_LINEAGE_COMMANDS
            else "dbt"
        )
        inv_args = _build_dbt_kpo_invocation_args(inv, executable=executable)
        arguments.extend(inv_args)
        merged_vars = (dict(action.params) if action.params else {}) | (
            dict(inv.vars) if inv.vars else {}
        )
        var_env_map: dict[str, str] = {}
        for key, val in merged_vars.items():
            env_key = _dbt_kpo_var_env_name(inv_idx, key)
            env_vars[env_key] = str(val)
            var_env_map[key] = env_key
        entry: dict[str, Any] = {
            "arg_count": len(inv_args),
            "extra_args_count": len(inv.extra_args or ()),
            "vars": var_env_map,
        }
        if inv.args:
            args_skeleton, arg_patches = _extract_kpo_args_plan(
                inv_idx, inv.args, env_vars
            )
            entry["args"] = args_skeleton
            if arg_patches:
                entry["arg_patches"] = arg_patches
        plan.append(entry)
    env_vars["DBT_KPO_PLAN"] = json.dumps(plan, sort_keys=True)
    return env_vars, arguments


def _split_destination_table(destination_table: str) -> list[str]:
    """Splits ``project.dataset.table`` on dots outside Jinja blocks."""
    parts: list[str] = []
    start = 0
    idx = 0
    length = len(destination_table)

    while idx < length:
        delim = next(
            (
                pair
                for pair in JINJA_BLOCK_DELIMITERS
                if destination_table.startswith(pair[0], idx)
            ),
            None,
        )
        if delim is not None:
            open_tok, close_tok = delim
            end = destination_table.find(close_tok, idx + len(open_tok))

            if end == -1:
                raise ValueError("Unclosed Jinja template in destinationTable.")

            idx = end + len(close_tok)
            continue

        if destination_table[idx] == ".":
            parts.append(destination_table[start:idx])
            start = idx + 1

        idx += 1

    parts.append(destination_table[start:])

    return parts


def build_bq_configuration(
    query: str | None,
    labels: Mapping[str, str] | None,
    params: Mapping[str, Any] | None,
    destination_table: str | None,
) -> dict[str, Any]:
    """Builds and validates the `configuration` dict for BigQuery SQL jobs."""
    sql = query or ""
    configuration: dict[str, Any] = {
        # Will be converted to JobConfigurationQuery in Protobuf. It can be set
        # up via google.cloud.bigquery.job.query.QueryJobConfig.
        "query": {"query": query, "useLegacySql": False},
        "labels": labels,
    }
    if params:
        configuration["query"]["queryParameters"] = [
            {
                "name": key,
                # NOTE: The limitation of Dataproc engines requiring string-typed
                # arguments applies to BigQuery SQL actions as well.
                "parameterType": {"type": "STRING"},
                "parameterValue": {"value": value},
            }
            for key, value in params.items()
        ]
    if not sql.strip().upper().startswith("CREATE"):
        configuration["query"]["writeDisposition"] = "WRITE_TRUNCATE"
        configuration["query"]["createDisposition"] = "CREATE_IF_NEEDED"
    if destination_table:
        parts = _split_destination_table(destination_table)
        if len(parts) != 3 or not all(parts):
            raise ValueError(
                "destinationTable should be in format 'project.dataset.table'"
            )

        dest = dict(zip(BQ_DEST_PART_NAMES, parts))
        validate_bq_destination_table_dict(dest, allow_jinja=True)
        configuration["query"]["destinationTable"] = dest

    return configuration


def resolve_bq_dts_time_kwargs(spec: Any) -> dict[str, Any]:
    """Resolves `requested_run_time` and `requested_time_range` for BQ DTS."""
    run_time: Any = spec.requested_run_time
    time_range: Any = spec.requested_time_range
    if spec.runtime_params:
        if run_time is None:
            run_time = spec.runtime_params.get("requested_run_time")
        if time_range is None:
            time_range = spec.runtime_params.get("requested_time_range")
    if isinstance(run_time, str):
        run_time = iso_to_timestamp_dict(run_time)
    if isinstance(time_range, dict):
        time_range = {
            k: iso_to_timestamp_dict(v) if isinstance(v, str) else v
            for k, v in time_range.items()
        }
    if run_time is None and time_range is None:
        run_time = {
            "seconds": (
                "{{ logical_date.timestamp() | int if logical_date is "
                "defined else execution_date.timestamp() | int }}"
            )
        }
    return {
        "requested_run_time": run_time,
        "requested_time_range": time_range,
    }


def _dataproc_pyspark_config(
    action: DataprocOperatorActionModel,
    *,
    wrapper_uri: str | None = None,
    bucket_name: str | None = None,
    run_id: str | None = None,
) -> dict[str, Any]:
    if action.type == "notebook" and not wrapper_uri:
        wrapper_uri = (
            gcs_utils.get_run_notebook_gcs_path()
            if os.environ.get("GCS_BUCKET")
            else "gs://placeholder/run_notebook.py"
        )
    cfg = dataproc_utils.get_pyspark_batch_config(action, wrapper_uri)
    args = cfg.get("args")
    if action.type == "notebook" and isinstance(args, list) and len(args) >= 3:
        if args[1] is None and bucket_name is not None:
            args[1] = bucket_name
        if run_id is not None and args[2] == "{{ run_id }}":
            args[2] = run_id
    return cfg


def build_dataproc_batch_payload(
    action: DataprocOperatorActionModel,
    *,
    wrapper_uri: str | None = None,
    bucket_name: str | None = None,
    run_id: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Builds `(batch_dict, extra_kwargs)` for `DataprocCreateBatchOperator`."""
    from google.cloud import dataproc_v1

    job_specific_config: dict[str, Any] = {}
    extra_kwargs: dict[str, Any] = {}
    if action.type in ("pyspark", "notebook"):
        job_specific_config["pyspark_batch"] = _dataproc_pyspark_config(
            action,
            wrapper_uri=wrapper_uri,
            bucket_name=bucket_name,
            run_id=run_id,
        )
    elif action.type == "sql":
        spark_sql_batch: dict[str, Any] = {}
        if action.params:
            spark_sql_batch["query_variables"] = dict(action.params)
        if action.query:
            extra_kwargs["query"] = action.query
            extra_kwargs["gcs_bucket"] = os.environ.get("GCS_BUCKET")
        elif action.filename:
            spark_sql_batch["query_file_uri"] = action.filename
        job_specific_config["spark_sql_batch"] = spark_sql_batch

    runtime_config = copy.deepcopy(
        action.config.resource_profile.runtime_config or {}
    )
    environment_config = copy.deepcopy(
        action.config.resource_profile.environment_config or {}
    )
    if action.type in ("pyspark", "notebook"):
        execution_config = environment_config.setdefault("execution_config", {})
        if (
            execution_config.get("staging_bucket") is None
            and action.deps_bucket
        ):
            execution_config["staging_bucket"] = action.deps_bucket

    batch = dataproc_v1.types.Batch(
        **job_specific_config,
        runtime_config=runtime_config,
        environment_config=environment_config,
        labels=action.labels,
    )
    return type(batch).to_dict(batch), extra_kwargs


def build_dataproc_job_payload(
    action: DataprocOperatorActionModel,
    *,
    wrapper_uri: str | None = None,
    bucket_name: str | None = None,
    run_id: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Builds `(job_dict, extra_kwargs)` for `DataprocSubmitJobOperator`."""
    job: dict[str, Any] = {
        "placement": {"cluster_name": action.config.cluster_name},
        "reference": {"project_id": action.config.project_id},
        "labels": action.labels,
    }
    extra_kwargs: dict[str, Any] = {}
    if action.type == "sql":
        spark_sql_job: dict[str, Any] = {}
        if action.params:
            spark_sql_job["script_variables"] = dict(action.params)
        if action.query:
            extra_kwargs["query"] = action.query
            extra_kwargs["gcs_bucket"] = os.environ.get("GCS_BUCKET")
        elif action.filename:
            spark_sql_job["query_file_uri"] = action.filename
        if action.config.properties:
            spark_sql_job["properties"] = dict(action.config.properties)
        job["spark_sql_job"] = spark_sql_job
    else:
        # Handles both pyspark and notebook actions for GCE clusters via
        # DataprocSubmitJobOperator (using pyspark_job with run_notebook.py).
        pyspark_job = _dataproc_pyspark_config(
            action,
            wrapper_uri=wrapper_uri,
            bucket_name=bucket_name,
            run_id=run_id,
        )
        if action.py_files:
            pyspark_job["python_file_uris"] = action.py_files
        pyspark_job["properties"] = action.config.properties
        job["pyspark_job"] = pyspark_job
    return job, extra_kwargs


def build_vertex_model_dict(action: AIActionModel) -> dict[str, Any]:
    """Builds the `model` dict for Vertex AI `UploadModelOperator`."""
    ai_config: Any = action.config
    model: dict[str, Any] = {
        "display_name": ai_config.model_name,
        "artifact_uri": ai_config.model_artifact_uri,
        "container_spec": {"image_uri": ai_config.serving_container_image_uri},
    }
    if ai_config.description:
        model["description"] = ai_config.description
    if action.labels:
        model["labels"] = dict(action.labels)
    return model


def build_vertex_custom_job_dict(action: AIActionModel) -> dict[str, Any]:
    """Builds the `custom_job` dict for Vertex AI `CreateCustomJobOperator`."""
    ai_config: Any = action.config
    custom_job = dict(ai_config.custom_job or {})
    if action.labels:
        custom_job["labels"] = {
            **(custom_job.get("labels") or {}),
            **action.labels,
        }
    return custom_job


def policy_kwargs(action: Any, task_role: str) -> dict[str, Any]:
    """Builds execution timeout kwargs for `action`."""
    if task_role in _NO_TIMEOUT_ROLES:
        return {}
    return {
        "execution_timeout": (
            duration_to_timedelta(action.execution_timeout)
            if action.execution_timeout
            else None
        )
    }


def python_kwargs(
    action: PythonScriptActionModel | PythonVirtualenvActionModel,
    _defaults: Any,
    _context: RuntimeKwargsContext,
) -> dict[str, Any]:
    """Builds runtime kwargs for Python script and virtualenv operators."""
    return {"op_kwargs": dict(action.config.op_kwargs or {})}


def dbt_kwargs(
    action: DBTActionModel, defaults: Any, context: RuntimeKwargsContext
) -> dict[str, Any]:
    """Builds runtime kwargs for dbt PythonOperator and KPO tasks."""
    if action.execution_mode == "isolated":
        from kubernetes.client import models as k8s

        if not isinstance(action.source, DbtIsolatedExecutionModel):
            raise TypeError(
                "Expected DbtIsolatedExecutionModel for isolated "
                f"execution, got {type(action.source).__name__}."
            )
        cur_env = _extract_kpo_env_dict(
            getattr(context.operator, "env_vars", None)
        )
        output_gcs_uri = cur_env.get("DBT_OUTPUT_GCS_URI")
        pipeline_model = getattr(context.operator, "_op_pipeline_model", None)
        default_namespace = (
            getattr(
                getattr(pipeline_model, "metadata", None), "pipelineId", None
            )
            or cur_env.get("OPENLINEAGE_NAMESPACE")
            or "dbt"
        )
        env_vars, arguments = build_dbt_kpo_env_and_args(
            action,
            defaults,
            output_gcs_uri=output_gcs_uri,
            default_namespace=default_namespace,
        )
        if context.is_resolved and cur_env:
            base_defaults = getattr(pipeline_model, "defaults", None)
            base_env, _ = build_dbt_kpo_env_and_args(
                context.base_action,
                base_defaults,
                output_gcs_uri=output_gcs_uri,
                default_namespace=default_namespace,
            )
            env_vars = merge_rendered(cur_env, base_env, env_vars)
        kwargs: dict[str, Any] = {
            "image": action.source.custom_image_uri,
            "env_vars": [
                k8s.V1EnvVar(name=k, value=v) for k, v in env_vars.items()
            ],
            "arguments": arguments,
        }
        container_resources = build_k8s_container_resources(
            action.source.resources
        )
        if container_resources is not None:
            kwargs["container_resources"] = container_resources
        return kwargs

    current_op_kwargs = getattr(context.operator, "op_kwargs", None)
    output_gcs_uri = (
        current_op_kwargs.get("output_gcs_uri")
        if isinstance(current_op_kwargs, Mapping)
        else None
    )
    return {
        "op_kwargs": build_dbt_op_kwargs(
            action, defaults, output_gcs_uri=output_gcs_uri
        )
    }


def dataform_kwargs(
    action: DataformActionModel, defaults: Any, context: RuntimeKwargsContext
) -> dict[str, Any]:
    """Builds runtime kwargs for local and service Dataform operators."""
    if action.execution_mode == "service":
        service_config = action.dataform_service_config
        return {
            "project_id": (
                service_config.project_id or defaults.cloudDefault.project  # type: ignore[union-attr]
            ),
            "region": (
                service_config.region or defaults.cloudDefault.region  # type: ignore[union-attr]
            ),
            "repository_id": service_config.repository_id,  # type: ignore[union-attr]
            "workflow_invocation": service_config.workflow_invocation,  # type: ignore[union-attr]
        }

    labels_bound = _has_bound_prefix(context.action_paths, "labels")
    params_bound = _has_bound_prefix(context.action_paths, "params")
    if context.is_resolved and (labels_bound or params_bound):
        rendered_labels = getattr(context.operator, "labels", None) or {}
        effective_labels = (
            merge_rendered(
                rendered_labels,
                context.base_action.labels or {},
                action.labels or {},
            )
            if labels_bound
            else rendered_labels
        )
        current_arguments = getattr(context.operator, "arguments", None) or ()
        rendered_vars = (
            _parse_local_dataform_vars(current_arguments[0])
            if current_arguments and isinstance(current_arguments[0], str)
            else {}
        )
        effective_params = (
            merge_rendered(
                rendered_vars,
                context.base_action.params or {},
                action.params or {},
            )
            if params_bound
            else rendered_vars
        )
    else:
        effective_labels = dict(action.labels or {})
        effective_params = dict(action.params or {})
    return {
        "arguments": [
            build_local_dataform_cmd(effective_labels, effective_params)
        ],
        "labels": dict(effective_labels),
    }


def bq_operation_kwargs(
    action: BqOperationActionModel,
    defaults: Any,
    context: RuntimeKwargsContext,
) -> dict[str, Any]:
    """Builds runtime kwargs for BigQueryInsertJobOperator."""
    current_config = getattr(context.operator, "configuration", None) or {}
    current_query_config = (
        current_config.get("query") or {}
        if isinstance(current_config, Mapping)
        else {}
    )
    query = str(current_query_config.get("query") or action.query or "")
    params: Mapping[str, Any] | None = action.params
    if context.is_resolved:
        rendered_query_params = extract_bq_query_params(current_query_config)
        aligned_params = _align_map_order(
            context.base_action.params, action.params
        )
        params = (
            merge_rendered(
                rendered_query_params,
                context.base_action.params or {},
                aligned_params,
            )
            if aligned_params
            else None
        )

    return {
        "location": action.config.location,
        "project_id": defaults.cloudDefault.project,
        "configuration": build_bq_configuration(
            query, action.labels, params, action.config.destination_table
        ),
        "impersonation_chain": action.impersonation_chain,
    }


def _extract_current_pyspark_spec(
    operator: Any, is_batch: bool
) -> tuple[Mapping[str, Any], Sequence[Any]]:
    workload_spec = getattr(operator, "batch" if is_batch else "job", None)
    raw_pyspark_spec = (
        workload_spec.get("pyspark_batch" if is_batch else "pyspark_job")
        if isinstance(workload_spec, Mapping)
        else None
    )
    pyspark_spec = (
        raw_pyspark_spec if isinstance(raw_pyspark_spec, Mapping) else {}
    )
    raw_args = pyspark_spec.get("args")
    current_args = raw_args if isinstance(raw_args, list) else ()
    return pyspark_spec, current_args


def _resolve_dataproc_runtime_action(
    action: DataprocOperatorActionModel,
    context: RuntimeKwargsContext,
    current_args: Sequence[Any],
) -> DataprocOperatorActionModel:
    aligned_params = _align_map_order(context.base_action.params, action.params)
    effective_output_prefix = action.output_uri_prefix
    if action.type == "notebook":
        try:
            rendered_params = (
                json.loads(current_args[3])
                if len(current_args) > 3 and isinstance(current_args[3], str)
                else {}
            )
        except json.JSONDecodeError as err:
            task_name = getattr(context.operator, "task_id", None) or (
                action.name
            )
            raise ValueError(
                f"Failed to parse rendered notebook params JSON for task "
                f"'{task_name}': {err}"
            ) from err
        if (
            "output_uri_prefix" not in context.action_paths
            and action.output_uri_prefix
            and len(current_args) > 1
            and isinstance(current_args[1], str)
            and current_args[1].startswith("gs://")
        ):
            effective_output_prefix = current_args[1]
    else:
        rendered_params = _parse_pyspark_args(current_args)

    merged_params = (
        merge_rendered(
            rendered_params, context.base_action.params or {}, aligned_params
        )
        if aligned_params
        else None
    )
    return dataclasses.replace(
        action, params=merged_params, output_uri_prefix=effective_output_prefix
    )


def dataproc_kwargs(
    action: DataprocOperatorActionModel,
    defaults: Any,
    context: RuntimeKwargsContext,
) -> dict[str, Any]:
    """Builds runtime kwargs for Dataproc Serverless and GCE operators."""
    is_batch = action.engine.engine_type == "dataproc-serverless"
    if not is_batch and context.task_role in (
        TASK_ROLE_CREATE_CLUSTER,
        TASK_ROLE_DELETE_CLUSTER,
    ):
        cluster_kwargs: dict[str, Any] = {
            "project_id": action.config.project_id,
            "region": action.config.region,
            "cluster_name": action.config.cluster_name,
            "impersonation_chain": action.impersonation_chain,
        }
        if context.task_role == TASK_ROLE_CREATE_CLUSTER:
            cluster_config = copy.deepcopy(action.config.cluster_config or {})
            if action.deps_bucket:
                cluster_config["config_bucket"] = action.deps_bucket
            cluster_kwargs["cluster_config"] = cluster_config
            cluster_kwargs["labels"] = action.labels
        return cluster_kwargs

    notebook_options: dict[str, Any] = {}
    effective_action = action
    if action.type in ("notebook", "pyspark"):
        pyspark_spec, current_args = _extract_current_pyspark_spec(
            context.operator, is_batch
        )
        if action.type == "notebook":
            notebook_options = {
                "wrapper_uri": str(
                    pyspark_spec.get("main_python_file_uri") or ""
                ),
                "bucket_name": (
                    current_args[1]
                    if len(current_args) > 1
                    and isinstance(current_args[1], str)
                    else ""
                ),
            }
        if context.is_resolved:
            effective_action = _resolve_dataproc_runtime_action(
                action, context, current_args
            )

    run_id = context.run_id if context.is_resolved else None
    if is_batch:
        batch_dict, extra_kwargs = build_dataproc_batch_payload(
            effective_action, run_id=run_id, **notebook_options
        )
        return {
            "region": effective_action.region,
            "project_id": defaults.cloudDefault.project,
            "batch": batch_dict,
            "impersonation_chain": effective_action.impersonation_chain,
            **extra_kwargs,
        }
    is_ephemeral = effective_action.engine.cluster_mode == "ephemeral"
    job_dict, extra_kwargs = build_dataproc_job_payload(
        effective_action, run_id=run_id, **notebook_options
    )
    return {
        "job": job_dict,
        "region": (
            effective_action.config.region
            if is_ephemeral
            else effective_action.region
        ),
        "project_id": (
            effective_action.config.project_id
            if is_ephemeral
            else defaults.cloudDefault.project
        ),
        "impersonation_chain": effective_action.impersonation_chain,
        **extra_kwargs,
    }


def bq_dts_kwargs(
    action: DataIngestionActionModel,
    defaults: Any,
    context: RuntimeKwargsContext,
) -> dict[str, Any]:
    """Builds runtime kwargs for BigQuery DTS start and sensor tasks."""
    dts_config = action.config
    dts_kwargs: dict[str, Any] = {
        "transfer_config_id": dts_config.transfer_config_id,
        "project_id": dts_config.project_id or defaults.cloudDefault.project,
        "location": dts_config.location or defaults.cloudDefault.region,
        "impersonation_chain": dts_config.impersonation_chain,
    }
    if context.task_role != TASK_ROLE_DTS_SENSOR:
        dts_kwargs.update(resolve_bq_dts_time_kwargs(dts_config))
    return dts_kwargs


def trigger_pipeline_kwargs(
    action: OrchestrationPipelineActionModel,
    _defaults: Any,
    _context: RuntimeKwargsContext,
) -> dict[str, Any]:
    """Builds runtime kwargs for TriggerDagRunOperator tasks."""
    return {
        "wait_for_completion": bool(action.wait_for_completion),
        "conf": dict(action.params) if action.params else None,
    }


def ai_kwargs(
    action: AIActionModel, _defaults: Any, _context: RuntimeKwargsContext
) -> dict[str, Any]:
    """Builds runtime kwargs for Vertex AI Agent Platform operators."""
    ai_config: Any = action.config
    if action.ai_action_type == "model_upload":
        return {
            "project_id": ai_config.project_id,
            "region": ai_config.location,
            "model": build_vertex_model_dict(action),
            "impersonation_chain": ai_config.impersonation_chain,
        }
    if action.ai_action_type == "batch_inference":
        return {
            "project_id": ai_config.project_id,
            "region": ai_config.location,
            "job_display_name": ai_config.job_display_name,
            "model_name": ai_config.model_name,
            "instances_format": ai_config.instances_format or "jsonl",
            "predictions_format": ai_config.predictions_format or "jsonl",
            "bigquery_source": ai_config.bigquery_source,
            "gcs_source": ai_config.gcs_source,
            "bigquery_destination_prefix": (
                ai_config.bigquery_destination_prefix
            ),
            "gcs_destination_prefix": ai_config.gcs_destination_prefix,
            "labels": action.labels,
            "impersonation_chain": ai_config.impersonation_chain,
        }
    if action.ai_action_type == "create_and_run_custom_job":
        return {
            "project_id": ai_config.project_id,
            "region": ai_config.location,
            "custom_job": build_vertex_custom_job_dict(action),
            "impersonation_chain": ai_config.impersonation_chain,
        }
    return {}


def airflow_task_kwargs(
    action: AirflowActionModel, _defaults: Any, _context: RuntimeKwargsContext
) -> dict[str, Any]:
    """Builds runtime kwargs for generic Airflow operator tasks."""
    return filter_airflow_task_params(action.params)
