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
"""Local Dataform KubernetesPodOperator entrypoint and security validation."""

from __future__ import annotations

import copy
import re
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from orchestration_pipelines_lib.utils.sql_validator import (
    JINJA_BLOCK_DELIMITERS,
    format_value_for_error,
)

__all__ = [
    "LOCAL_DATAFORM_JOB_LABEL_PREFIX",
    "LOCAL_DATAFORM_SHELL_ARG0",
    "LOCAL_DATAFORM_SHELL_CMDS",
    "LOCAL_DATAFORM_SHELL_SCRIPT",
    "LOCAL_DATAFORM_VAR_PREFIX",
    "build_local_dataform_arguments",
    "has_jinja_template",
    "parse_local_dataform_vars",
    "validate_local_dataform_gcs_path",
    "validate_local_dataform_operator",
]

LOCAL_DATAFORM_SHELL_CMDS = ("/bin/sh", "-c")
LOCAL_DATAFORM_SHELL_ARG0 = "dataform-runner"
LOCAL_DATAFORM_JOB_LABEL_PREFIX = "--job-label="
LOCAL_DATAFORM_VAR_PREFIX = "--var="
# Static POSIX shell entrypoint: labels and params are passed strictly via
# positional argv (`--job-label=k=v`, `--var=k=v`) so Airflow Jinja values
# are never interpolated into `/bin/sh -c`.
LOCAL_DATAFORM_SHELL_SCRIPT = (
    'gcloud storage cp --recursive "${GCS_BUCKET_PATH:?}/*" . && '
    'labels="" && vars="" && '
    'for arg in "$@"; do '
    'case "$arg" in '
    '--job-label=*) val="${arg#--job-label=}"; '
    'labels="${labels:+$labels,}$val" ;; '
    '--var=*) val="${arg#--var=}"; '
    'vars="${vars:+$vars,}$val" ;; '
    "*) exit 2 ;; "
    "esac; "
    "done && "
    "set -- --timeout=60s && "
    '{ [ -z "$labels" ] || set -- "$@" "--job-labels=$labels"; } && '
    '{ [ -z "$vars" ] || set -- "$@" "--vars=$vars"; } && '
    'exec dataform run "$@"'
)

_DATAFORM_KEY_RE = re.compile(r"^[a-zA-Z0-9_-]+$")
_DATAFORM_LABEL_VALUE_RE = re.compile(r"^[a-zA-Z0-9_.-]{1,63}$")
_UNSAFE_DATAFORM_PARAM_RE = re.compile(
    r"[\x00-\x1f\x7f-\x9f\u2028\u2029'\"`\\;|&$,]"
)
_GCS_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$")
_GCS_PATH_SEGMENT_RE = re.compile(r"^[a-zA-Z0-9._:@+-]+$")


def _is_valid_dataform_label(val: str) -> bool:
    return bool(_DATAFORM_LABEL_VALUE_RE.fullmatch(val))


def _is_valid_dataform_param(val: str) -> bool:
    return bool(val) and not _UNSAFE_DATAFORM_PARAM_RE.search(val)


def has_jinja_template(value: str) -> bool:
    """Returns True if `value` contains an Airflow Jinja delimiter pair."""
    return any(
        0
        <= (idx := value.find(open_tok))
        < value.find(close_tok, idx + len(open_tok))
        for open_tok, close_tok in JINJA_BLOCK_DELIMITERS
    )


def validate_local_dataform_gcs_path(gcs_path: Any) -> str:
    """Validates and normalizes `GCS_BUCKET_PATH` (`gs://<bucket>[/<path>]`)."""
    if not isinstance(gcs_path, str) or not gcs_path.startswith("gs://"):
        raise ValueError(
            "Invalid local Dataform GCS_BUCKET_PATH: "
            f"{format_value_for_error(gcs_path)}."
        )
    remainder = gcs_path.removeprefix("gs://").rstrip("/")
    bucket, sep, obj_path = remainder.partition("/")
    if not _GCS_BUCKET_RE.fullmatch(bucket) or ".." in bucket:
        raise ValueError(
            "Invalid local Dataform GCS_BUCKET_PATH: "
            f"{format_value_for_error(gcs_path)}."
        )
    if sep and any(
        not seg or seg in (".", "..") or not _GCS_PATH_SEGMENT_RE.fullmatch(seg)
        for seg in obj_path.split("/")
    ):
        raise ValueError(
            "Invalid local Dataform GCS_BUCKET_PATH: "
            f"{format_value_for_error(gcs_path)}."
        )
    return f"gs://{remainder}"


def _validate_dataform_map(
    values: Any, *, kind: str, is_valid_value: Callable[[str], bool]
) -> dict[str, str]:
    if values is None:
        return {}
    if not isinstance(values, Mapping):
        raise ValueError(
            f"Invalid local Dataform {kind}s: expected mapping, got "
            f"{type(values).__name__}."
        )
    validated: dict[str, str] = {}
    for key, val in values.items():
        if not isinstance(key, str) or not _DATAFORM_KEY_RE.fullmatch(key):
            raise ValueError(
                f"Invalid local Dataform {kind} key: "
                f"{format_value_for_error(key)}."
            )
        if not isinstance(val, str) or not is_valid_value(val):
            raise ValueError(
                f"Invalid local Dataform {kind} '{key}': "
                f"{format_value_for_error(val)}."
            )
        validated[key] = val
    return validated


def build_local_dataform_arguments(
    labels: Mapping[str, Any] | None, params: Mapping[str, Any] | None
) -> list[str]:
    """Builds local Dataform KPO `arguments` without shell interpolation."""
    arguments = [LOCAL_DATAFORM_SHELL_SCRIPT, LOCAL_DATAFORM_SHELL_ARG0]
    for key, val in (labels or {}).items():
        arguments.append(f"{LOCAL_DATAFORM_JOB_LABEL_PREFIX}{key}={val}")
    for key, val in (params or {}).items():
        arguments.append(f"{LOCAL_DATAFORM_VAR_PREFIX}{key}={val}")
    return arguments


def _parse_local_dataform_arguments(
    arguments: Any,
) -> tuple[dict[str, str], dict[str, str]]:
    if (
        not isinstance(arguments, Sequence)
        or isinstance(arguments, (str, bytes))
        or len(arguments) < 2
        or arguments[0] != LOCAL_DATAFORM_SHELL_SCRIPT
        or arguments[1] != LOCAL_DATAFORM_SHELL_ARG0
    ):
        raise ValueError("Invalid local Dataform arguments.")
    parsed_labels: dict[str, str] = {}
    parsed_params: dict[str, str] = {}
    for arg in arguments[2:]:
        if not isinstance(arg, str):
            raise ValueError(
                "Invalid local Dataform argument: "
                f"{format_value_for_error(arg)}."
            )
        for prefix, target in (
            (LOCAL_DATAFORM_JOB_LABEL_PREFIX, parsed_labels),
            (LOCAL_DATAFORM_VAR_PREFIX, parsed_params),
        ):
            if arg.startswith(prefix):
                key, sep, val = arg.removeprefix(prefix).partition("=")
                if not sep or key in target:
                    raise ValueError(
                        "Invalid local Dataform argument: "
                        f"{format_value_for_error(arg)}."
                    )
                target[key] = val
                break
        else:
            raise ValueError(
                "Invalid local Dataform argument: "
                f"{format_value_for_error(arg)}."
            )
    return parsed_labels, parsed_params


def parse_local_dataform_vars(arguments: Any) -> dict[str, str]:
    """Extracts `--var=k=v` entries from local Dataform KPO `arguments`."""
    if not isinstance(arguments, Sequence) or isinstance(
        arguments, (str, bytes)
    ):
        return {}
    parsed: dict[str, str] = {}
    for arg in arguments[2:]:
        if isinstance(arg, str) and arg.startswith(LOCAL_DATAFORM_VAR_PREFIX):
            key, sep, val = arg.removeprefix(
                LOCAL_DATAFORM_VAR_PREFIX
            ).partition("=")
            if sep:
                parsed[key] = val
    return parsed


def validate_local_dataform_operator(operator: Any) -> None:
    """Validates rendered local Dataform cmds, env_vars, labels, and arguments."""
    cmds = getattr(operator, "cmds", None)
    if (
        not isinstance(cmds, Sequence)
        or isinstance(cmds, (str, bytes))
        or tuple(cmds) != LOCAL_DATAFORM_SHELL_CMDS
    ):
        raise ValueError(
            f"Invalid local Dataform cmds: {format_value_for_error(cmds)}."
        )

    env_vars = getattr(operator, "env_vars", None)
    if isinstance(env_vars, Mapping) and "GCS_BUCKET_PATH" in env_vars:
        operator.env_vars = {
            **env_vars,
            "GCS_BUCKET_PATH": validate_local_dataform_gcs_path(
                env_vars["GCS_BUCKET_PATH"]
            ),
        }
    elif isinstance(env_vars, Sequence) and not isinstance(
        env_vars, (str, bytes)
    ):
        found_gcs_path = False
        updated_env_vars = []
        for entry in env_vars:
            if getattr(entry, "name", None) != "GCS_BUCKET_PATH":
                updated_env_vars.append(entry)
                continue
            found_gcs_path = True
            if getattr(entry, "value_from", None) is not None:
                raise ValueError(
                    "Invalid local Dataform GCS_BUCKET_PATH: "
                    "'value_from' unsupported."
                )
            normalized = validate_local_dataform_gcs_path(
                getattr(entry, "value", None)
            )
            copied_entry = copy.copy(entry)
            copied_entry.value = normalized
            updated_env_vars.append(copied_entry)
        if not found_gcs_path:
            raise ValueError(
                "Local Dataform task is missing required 'GCS_BUCKET_PATH'."
            )
        operator.env_vars = updated_env_vars
    else:
        raise ValueError(
            "Local Dataform task is missing required 'GCS_BUCKET_PATH'."
        )

    labels = _validate_dataform_map(
        getattr(operator, "labels", None),
        kind="label",
        is_valid_value=_is_valid_dataform_label,
    )
    arg_labels, arg_params = _parse_local_dataform_arguments(
        getattr(operator, "arguments", None)
    )
    _validate_dataform_map(
        arg_labels, kind="label", is_valid_value=_is_valid_dataform_label
    )
    params = _validate_dataform_map(
        arg_params, kind="param", is_valid_value=_is_valid_dataform_param
    )
    operator.labels = labels
    operator.arguments = build_local_dataform_arguments(labels, params)
