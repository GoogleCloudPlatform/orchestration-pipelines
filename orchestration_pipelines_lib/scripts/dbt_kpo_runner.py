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
"""Standalone container entrypoint for isolated dbt executions.

This module is read as source text and passed to ``python3 -c`` inside the
container pod, so it must only import from the Python standard library and
must not contain Airflow Jinja template delimiters.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Mapping, Sequence

_ARTIFACT_FILES = (
    "target/manifest.json",
    "target/run_results.json",
    "target/catalog.json",
    "target/sources.json",
    "logs/dbt.log",
)


def run(argv: Sequence[str], environ: Mapping[str, str]) -> int:
    """Downloads the dbt project, runs planned invocations, and uploads outputs."""
    project_path = environ["DBT_PROJECT_GCS_PATH"].rstrip("/")
    output_uri = environ.get("DBT_OUTPUT_GCS_URI")
    plan = json.loads(environ["DBT_KPO_PLAN"])

    with tempfile.TemporaryDirectory() as workdir:
        download_rc = subprocess.run(
            [
                "gcloud",
                "storage",
                "cp",
                "--recursive",
                f"{project_path}/*",
                ".",
            ],
            cwd=workdir,
            check=False,
        ).returncode
        if download_rc:
            return download_rc

        for stale_dir in ("target", "logs"):
            shutil.rmtree(os.path.join(workdir, stale_dir), ignore_errors=True)

        idx = 0
        dbt_rc = 0
        for inv in plan:
            arg_count = inv["arg_count"]
            cmd = list(argv[idx : idx + arg_count])
            idx += arg_count
            insert_at = len(cmd) - inv.get("extra_args_count", 0)

            inv_args = inv.get("args")
            if inv_args is not None:
                for path, env_key in inv.get("arg_patches", []):
                    node = inv_args
                    for step in path[:-1]:
                        node = node[step]
                    node[path[-1]] = environ[env_key]
                cmd[insert_at:insert_at] = ["--args", json.dumps(inv_args)]
                insert_at += 2

            inv_vars = {
                key: environ[env_key]
                for key, env_key in inv.get("vars", {}).items()
            }
            if inv_vars:
                cmd[insert_at:insert_at] = ["--vars", json.dumps(inv_vars)]

            dbt_rc = subprocess.run(cmd, cwd=workdir, check=False).returncode
            if dbt_rc:
                break

        if output_uri:
            files = [
                f"./{rel_path}"
                for rel_path in _ARTIFACT_FILES
                if os.path.isfile(os.path.join(workdir, rel_path))
            ]
            if files:
                upload_rc = subprocess.run(
                    ["gcloud", "storage", "cp", *files, output_uri],
                    cwd=workdir,
                    check=False,
                ).returncode
                if upload_rc:
                    print(
                        f"Warning: Failed to sync dbt artifacts to {output_uri}",
                        file=sys.stderr,
                    )

        kc_rc = 0
        if "DBT_KC_ENTRY_GROUP" in environ:
            if os.path.isfile(os.path.join(workdir, "target/manifest.json")):
                kc_cmd = [
                    "gcloud",
                    "dataplex",
                    "dbt",
                    "metadata-jobs",
                    "create",
                    f"--project={environ['DBT_KC_PROJECT_ID']}",
                    f"--location={environ['DBT_KC_LOCATION']}",
                    "--artifacts-path=./target",
                    f"--entry-group={environ['DBT_KC_ENTRY_GROUP']}",
                    f"--storage-uri={environ['DBT_KC_STORAGE_URI']}",
                    *json.loads(environ.get("DBT_KC_FLAGS", "[]")),
                ]
                kc_rc = subprocess.run(
                    kc_cmd,
                    cwd=workdir,
                    check=False,
                ).returncode
            else:
                print(
                    "Warning: Skipping Knowledge Catalog metadata ingestion: "
                    "./target/manifest.json not found.",
                    file=sys.stderr,
                )

        return dbt_rc or kc_rc


if __name__ == "__main__":
    sys.exit(run(sys.argv[1:], os.environ))
