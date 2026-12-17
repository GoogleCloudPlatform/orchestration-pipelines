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
"""Unit tests for local Dataform KPO entrypoint and security validation."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
import types
from typing import Any

import pytest

from orchestration_pipelines_lib.utils import dataform_validator


def test_jinja_detection_gcs_path_truncation_and_var_parsing():
    """Tests Jinja delimiter ordering, error truncation, and argument parsing."""
    assert not dataform_validator.has_jinja_template("gs://bkt/}}bad{{")
    assert dataform_validator.has_jinja_template("gs://bkt/{{ ds }}")

    long_bad_gcs = f"gs://bkt/{'a' * 150}; id"
    with pytest.raises(ValueError, match=r"\.\.\. \(\d+ chars\)"):
        dataform_validator.validate_local_dataform_gcs_path(long_bad_gcs)

    assert dataform_validator.parse_local_dataform_vars("not-a-seq") == {}
    assert dataform_validator.parse_local_dataform_vars(["dataform run"]) == {}
    args = dataform_validator.build_local_dataform_arguments(
        {"lbl": "safe_lbl"},
        {
            "flag": "val --with-dash",
            "dt": "2026-10-22",
            "with_comma": "a,injected=1",
        },
    )
    assert dataform_validator.parse_local_dataform_vars(args) == {
        "flag": "val --with-dash",
        "dt": "2026-10-22",
        "with_comma": "a,injected=1",
    }

    op = types.SimpleNamespace(
        cmds=["/bin/sh", "-c"],
        env_vars={"GCS_BUCKET_PATH": "gs://my-bkt/ws/"},
        labels={"env": "prod"},
        arguments=dataform_validator.build_local_dataform_arguments(
            {"env": "prod"}, {"k": "v"}
        ),
    )
    dataform_validator.validate_local_dataform_operator(op)
    assert op.env_vars == {"GCS_BUCKET_PATH": "gs://my-bkt/ws"}


@pytest.mark.parametrize(
    ("bad_attrs", "match"),
    [
        ({"cmds": ["/bin/bash", "-c"]}, "Invalid local Dataform cmds"),
        ({"env_vars": {}}, "missing required 'GCS_BUCKET_PATH'"),
        (
            {
                "env_vars": [
                    types.SimpleNamespace(
                        name="OTHER", value="x", value_from=None
                    )
                ]
            },
            "missing required 'GCS_BUCKET_PATH'",
        ),
        (
            {
                "env_vars": [
                    types.SimpleNamespace(
                        name="GCS_BUCKET_PATH", value=None, value_from=object()
                    )
                ]
            },
            "'value_from' unsupported",
        ),
        ({"labels": ["not-a-map"]}, "Invalid local Dataform labels"),
        ({"labels": {"bad key": "prod"}}, "Invalid local Dataform label key"),
        ({"arguments": ["tampered"]}, "Invalid local Dataform arguments"),
        ({"extra_arg": 123}, "Invalid local Dataform argument"),
        ({"extra_arg": "--var=no_equals"}, "Invalid local Dataform argument"),
        (
            {"extra_args": ["--var=k=1", "--var=k=2"]},
            "Invalid local Dataform argument",
        ),
        (
            {"extra_arg": "--job-label=env=bad;id"},
            "Invalid local Dataform label 'env'",
        ),
        ({"extra_arg": "--evil-flag"}, "Invalid local Dataform argument"),
    ],
    ids=[
        "bad_cmds",
        "empty_env_map",
        "missing_env_seq",
        "env_value_from",
        "non_map_labels",
        "bad_label_key",
        "tampered_args",
        "non_str_arg",
        "var_missing_equals",
        "duplicate_var",
        "bad_job_label_arg",
        "unknown_flag",
    ],
)
def test_validate_local_dataform_operator_rejects_invalid_inputs(
    bad_attrs, match
):
    """Tests validate_local_dataform_operator rejects malformed operator state."""
    header = dataform_validator.build_local_dataform_arguments({}, {})
    attrs: dict[str, Any] = {
        "cmds": ["/bin/sh", "-c"],
        "env_vars": {"GCS_BUCKET_PATH": "gs://my-bkt/ws"},
        "labels": None,
        "arguments": list(header),
    }
    if "extra_arg" in bad_attrs:
        attrs["arguments"] = [*header, bad_attrs["extra_arg"]]
    elif "extra_args" in bad_attrs:
        attrs["arguments"] = [*header, *bad_attrs["extra_args"]]
    else:
        attrs.update(bad_attrs)
    with pytest.raises(ValueError, match=match):
        dataform_validator.validate_local_dataform_operator(
            types.SimpleNamespace(**attrs)
        )


def test_local_dataform_shell_entrypoint_prevents_injection_and_globbing(
    tmp_path,
):
    """Executes the real `/bin/sh -c` entrypoint against stub binaries."""
    bin_dir, work_dir = tmp_path / "bin", tmp_path / "work"
    bin_dir.mkdir()
    (work_dir / "gs:" / "my-bkt" / "ws").mkdir(parents=True)
    (work_dir / "gs:" / "my-bkt" / "ws" / "decoy").write_text(
        "x", encoding="utf-8"
    )

    logs = {}
    for tool in ("gcloud", "dataform"):
        out = tmp_path / f"{tool}.json"
        logs[tool] = out
        stub = bin_dir / tool
        stub.write_text(
            f"#!{sys.executable}\n"
            "import json, sys\n"
            f"open({str(out)!r}, 'w').write(json.dumps(sys.argv[1:]))\n",
            encoding="utf-8",
        )
        stub.chmod(stub.stat().st_mode | stat.S_IXUSR)

    env = {
        "PATH": f"{bin_dir}:{os.environ.get('PATH', '/usr/bin:/bin')}",
        "GCS_BUCKET_PATH": "gs://my-bkt/ws",
    }
    marker = tmp_path / "pwned"
    args = dataform_validator.build_local_dataform_arguments(
        {"lbl": f"'; touch {marker}; '"},
        {"p1": f"$(touch {marker})", "p2": f"`touch {marker}`", "p3": "*"},
    )
    res = subprocess.run(
        [*dataform_validator.LOCAL_DATAFORM_SHELL_CMDS, *args],
        cwd=work_dir,
        env=env,
        check=False,
        timeout=10,
    )
    assert res.returncode == 0
    assert not marker.exists()
    assert json.loads(logs["gcloud"].read_text()) == [
        "storage",
        "cp",
        "--recursive",
        "gs://my-bkt/ws/*",
        ".",
    ]
    assert json.loads(logs["dataform"].read_text()) == [
        "run",
        "--timeout=60s",
        f"--job-labels=lbl='; touch {marker}; '",
        f"--vars=p1=$(touch {marker}),p2=`touch {marker}`,p3=*",
    ]

    empty_args = dataform_validator.build_local_dataform_arguments({}, {})
    empty_res = subprocess.run(
        [*dataform_validator.LOCAL_DATAFORM_SHELL_CMDS, *empty_args],
        cwd=work_dir,
        env=env,
        check=False,
        timeout=10,
    )
    assert empty_res.returncode == 0
    assert json.loads(logs["dataform"].read_text()) == ["run", "--timeout=60s"]
    assert (
        subprocess.run(
            [*dataform_validator.LOCAL_DATAFORM_SHELL_CMDS, *empty_args],
            cwd=work_dir,
            env={**env, "GCS_BUCKET_PATH": ""},
            check=False,
            timeout=10,
        ).returncode
        != 0
    )
    assert (
        subprocess.run(
            [
                *dataform_validator.LOCAL_DATAFORM_SHELL_CMDS,
                *empty_args,
                "--evil",
            ],
            cwd=work_dir,
            env=env,
            check=False,
            timeout=10,
        ).returncode
        == 2
    )
