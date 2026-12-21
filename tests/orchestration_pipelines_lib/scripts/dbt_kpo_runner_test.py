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
"""In-process unit tests for the standalone dbt KPO runner script."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from unittest.mock import patch

import pytest

from orchestration_pipelines_lib.dag_generator.airflow_adapters.common_utils import (  # noqa: E501
    runtime_kwargs,
)
from orchestration_pipelines_lib.scripts import dbt_kpo_runner
from orchestration_pipelines_lib.utils.sql_validator import (
    JINJA_BLOCK_DELIMITERS,
)


def test_runner_source_contains_no_jinja_delimiters():
    """Ensures dbt_kpo_runner.py can be passed in KPO arguments without Jinja collisions."""
    source = runtime_kwargs._load_dbt_kpo_runner_script()
    for open_tok, close_tok in JINJA_BLOCK_DELIMITERS:
        assert open_tok not in source
        assert close_tok not in source


@pytest.mark.parametrize(
    ("download_rc", "dbt_rcs", "create_files", "upload_rc", "expected_rc"),
    [
        (0, [0, 0], True, 0, 0),
        (1, [0], False, 0, 1),
        (0, [2, 0], False, 0, 2),
        (0, [0, 0], True, 1, 0),
    ],
    ids=[
        "happy_path",
        "download_fail",
        "short_circuit_no_stale_upload",
        "upload_warn",
    ],
)
def test_dbt_kpo_runner_run_lifecycle(
    download_rc, dbt_rcs, create_files, upload_rc, expected_rc, capsys
):
    """Tests dbt_kpo_runner.run in-process across download, dbt, and upload branches."""
    calls: list[list[str]] = []
    dbt_iter = iter(dbt_rcs)

    def _fake_run(cmd, *, cwd, check=False):
        calls.append(cmd)
        if cmd[:3] == ["gcloud", "storage", "cp"] and "--recursive" in cmd:
            stale = Path(cwd) / "target"
            stale.mkdir(parents=True, exist_ok=True)
            (stale / "manifest.json").write_text("stale", encoding="utf-8")
            return subprocess.CompletedProcess(cmd, download_rc)
        if cmd[0] == "dbt":
            if len(calls) == 2:
                assert not os.path.exists(os.path.join(cwd, "target"))
            if create_files:
                (Path(cwd) / "target").mkdir(parents=True, exist_ok=True)
                (Path(cwd) / "target/manifest.json").write_text(
                    "{}", encoding="utf-8"
                )
                (Path(cwd) / "logs").mkdir(parents=True, exist_ok=True)
                (Path(cwd) / "logs/dbt.log").write_text("ok", encoding="utf-8")
            return subprocess.CompletedProcess(cmd, next(dbt_iter))
        return subprocess.CompletedProcess(cmd, upload_rc)

    plan = [
        {
            "arg_count": 3,
            "extra_args_count": 1,
            "args": {"role": None, "nested": [None], "limit": 5},
            "arg_patches": [[["role"], "ARG_0"], [["nested", 0], "ARG_1"]],
            "vars": {"env": "VAR_0"},
        },
        {"arg_count": 2, "extra_args_count": 0, "vars": {}},
    ]
    environ = {
        "DBT_PROJECT_GCS_PATH": "gs://bkt/proj/",
        "DBT_OUTPUT_GCS_URI": "gs://out/run1/",
        "DBT_KPO_PLAN": json.dumps(plan),
        "ARG_0": 'admin"',
        "ARG_1": "tag",
        "VAR_0": "prod",
    }
    argv = ["dbt", "run-operation", "--extra", "dbt", "build"]

    with patch.object(dbt_kpo_runner.subprocess, "run", side_effect=_fake_run):
        rc = dbt_kpo_runner.run(argv, environ)

    assert rc == expected_rc
    if download_rc:
        assert len(calls) == 1
        return
    assert calls[1] == [
        "dbt",
        "run-operation",
        "--args",
        json.dumps({"role": 'admin"', "nested": ["tag"], "limit": 5}),
        "--vars",
        json.dumps({"env": "prod"}),
        "--extra",
    ]
    if dbt_rcs[0]:
        assert len(calls) == 2
    if create_files:
        assert calls[-1] == [
            "gcloud",
            "storage",
            "cp",
            "./target/manifest.json",
            "./logs/dbt.log",
            "gs://out/run1/",
        ]
        if upload_rc:
            assert (
                "Warning: Failed to sync dbt artifacts"
                in capsys.readouterr().err
            )


@pytest.mark.parametrize(
    ("create_manifest", "dbt_rc", "kc_rc", "expected_rc"),
    [
        (True, 0, 0, 0),
        (True, 0, 3, 3),
        (True, 2, 3, 2),
        (False, 0, 0, 0),
    ],
    ids=["kc_ok", "kc_fail", "dbt_rc_precedence", "missing_manifest_warn"],
)
def test_dbt_kpo_runner_knowledge_catalog(
    create_manifest, dbt_rc, kc_rc, expected_rc, capsys
):
    """Tests Knowledge Catalog ingestion and missing-manifest warning in-process."""
    calls: list[list[str]] = []

    def _fake_run(cmd, *, cwd, check=False):
        calls.append(cmd)
        if cmd[0] == "dbt":
            if create_manifest:
                (Path(cwd) / "target").mkdir(parents=True, exist_ok=True)
                (Path(cwd) / "target/manifest.json").write_text(
                    "{}", encoding="utf-8"
                )
            return subprocess.CompletedProcess(cmd, dbt_rc)
        if cmd[:3] == ["gcloud", "dataplex", "dbt"]:
            return subprocess.CompletedProcess(cmd, kc_rc)
        return subprocess.CompletedProcess(cmd, 0)

    environ = {
        "DBT_PROJECT_GCS_PATH": "gs://bkt/proj",
        "DBT_KPO_PLAN": json.dumps(
            [{"arg_count": 2, "extra_args_count": 0, "vars": {}}]
        ),
        "DBT_KC_PROJECT_ID": "kc-proj",
        "DBT_KC_LOCATION": "us-central1",
        "DBT_KC_ENTRY_GROUP": "kc-grp",
        "DBT_KC_STORAGE_URI": "gs://bkt/meta/",
        "DBT_KC_FLAGS": json.dumps(["--quiet", "--async"]),
    }

    with patch.object(dbt_kpo_runner.subprocess, "run", side_effect=_fake_run):
        rc = dbt_kpo_runner.run(["dbt", "build"], environ)

    assert rc == expected_rc
    if create_manifest:
        assert calls[-1] == [
            "gcloud",
            "dataplex",
            "dbt",
            "metadata-jobs",
            "create",
            "--project=kc-proj",
            "--location=us-central1",
            "--artifacts-path=./target",
            "--entry-group=kc-grp",
            "--storage-uri=gs://bkt/meta/",
            "--quiet",
            "--async",
        ]
    else:
        assert len(calls) == 2
        assert (
            "Warning: Skipping Knowledge Catalog metadata ingestion"
            in capsys.readouterr().err
        )
