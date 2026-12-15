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
"""Focused unit tests for runtime operator kwargs resolution."""

from __future__ import annotations

import datetime as dt
import json
import os
import textwrap
import types
from collections.abc import Mapping
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from orchestration_pipelines_lib import api
from orchestration_pipelines_lib.dag_generator.airflow_adapters.common_utils import (  # noqa: E501
    action_handler_registry,
    gcs_utils,
    runtime_kwargs,
)
from orchestration_pipelines_lib.internal_models.actions import (
    ComputeResourcesModel,
    DBTActionModel,
    DbtInvocationModel,
    DbtIsolatedExecutionModel,
    DbtLineageModel,
    DbtLocalExecutionModel,
)
from orchestration_pipelines_lib.utils import (
    dataform_validator,
    file_manager,
    sql_validator,
)
from tests.conftest import IS_AIRFLOW_2, SKIP_IF_NO_CUSTOM_JOB

if IS_AIRFLOW_2:
    from orchestration_pipelines_lib.dag_generator.airflow_adapters.airflow_2 import (  # noqa: E501
        adapter_imports,
    )
else:
    from orchestration_pipelines_lib.dag_generator.airflow_adapters.airflow_3 import (  # noqa: E501
        adapter_imports,
    )

_DEFAULT_JINJA = {
    "{{ ds }}": "2026-10-22",
    "{{ ds_nodash }}": "20261022",
    "{{ run_id }}": "run_2026_01",
    "{{ var.value.team }}": "analytics",
}


def _render_jinja(val: Any, subs: Mapping[str, str]) -> Any:
    if isinstance(val, str):
        for k, v in subs.items():
            val = val.replace(k, v)
        return val
    if isinstance(val, list):
        return [_render_jinja(item, subs) for item in val]
    if isinstance(val, dict):
        return {k: _render_jinja(v, subs) for k, v in val.items()}
    if hasattr(val, "name") and isinstance(getattr(val, "value", None), str):
        val.value = _render_jinja(val.value, subs)
        return val
    return val


def _run_pipeline_pre_execute(
    tmp_path,
    monkeypatch,
    actions_yaml: str,
    *,
    defaults_yaml: str = 'projectId: "${parameters.proj}"\nlocation: "${parameters.def_loc}"',
    parameters_yaml: str = "",
    xcoms: dict[str, Any] | None = None,
    post_render: Any = None,
    dag_run_conf: Mapping[str, Any] | None = None,
    variables: Mapping[str, Any] | None = None,
    render_real_jinja: bool = False,
) -> dict[str, Any]:
    """Generates a real DAG for a focused action snippet and runs pre_execute."""
    monkeypatch.setenv("GCS_BUCKET", "composer-bkt")
    monkeypatch.setenv("DAGS_FOLDER", str(tmp_path))
    monkeypatch.setattr(
        file_manager.FileManager,
        "get_blob_reference",
        lambda _self, p: (
            p
            if isinstance(p, str) and p.startswith("gs://")
            else f"gs://composer-bkt/{os.path.basename(p)}"
        ),
    )
    var_map = variables or {}
    monkeypatch.setattr(
        adapter_imports.get_variable_class(),
        "get",
        staticmethod(lambda k, default=None, **_: var_map.get(k, default)),
    )

    base_params = textwrap.dedent(
        """\
        proj: {type: string, default: resolved-proj}
        def_loc: {type: string, default: europe-west1}
        tbl: {type: string, default: orders}
        """
    )
    params_block = base_params + textwrap.dedent(parameters_yaml)
    yaml_body = (
        'modelVersion: "1.0"\n'
        "pipelineId: test-runtime-binding\n"
        "owner: data-eng\n"
        "runner: airflow\n"
        "defaults:\n"
        f"{textwrap.indent(textwrap.dedent(defaults_yaml), '  ')}\n"
        "parameters:\n"
        f"{textwrap.indent(params_block, '  ')}\n"
        "actions:\n"
        f"{textwrap.indent(textwrap.dedent(actions_yaml), '  ')}\n"
    )
    (tmp_path / "test-runtime-binding.yml").write_text(
        yaml_body, encoding="utf-8"
    )

    globals_dict: dict[str, Any] = {}
    with (
        patch.object(
            gcs_utils,
            "get_run_notebook_gcs_path",
            return_value="gs://composer-bkt/scripts/run_notebook.py",
        ),
        patch.object(gcs_utils, "upload_run_notebook_if_needed"),
    ):
        api.generate("test-runtime-binding.yml", globals_dict, str(tmp_path))

    dag = globals_dict["test-runtime-binding"]
    tasks = dag.task_dict
    xcom_map = xcoms or {}
    ctx = {
        "dag": dag,
        "dag_run": types.SimpleNamespace(
            run_id="run_2026_01",
            logical_date=dt.datetime(2026, 10, 22, 12, 0, tzinfo=dt.UTC),
            conf=dict(dag_run_conf or {}),
        ),
        "ti": types.SimpleNamespace(
            xcom_pull=lambda task_ids=None, key=None: xcom_map.get(task_ids)
        ),
        "params": {},
    }
    for task in tasks.values():
        if render_real_jinja:
            task.render_template_fields(ctx)
        else:
            for field in getattr(task, "template_fields", ()):
                if hasattr(task, field):
                    setattr(
                        task,
                        field,
                        _render_jinja(getattr(task, field), _DEFAULT_JINJA),
                    )
    if post_render:
        post_render(tasks)
    for task_id, task in tasks.items():
        if task_id != "init_orchestration_pipeline_context":
            task.pre_execute(ctx)
    return tasks


def test_runtime_kwargs_registry_covers_all_action_handlers():
    """Every action in action_handler_registry must have a runtime handler."""
    parse_handlers = action_handler_registry.get_action_handlers(
        adapter_imports.get_imports()
    )
    assert set(parse_handlers) == set(
        action_handler_registry.RUNTIME_KWARGS_HANDLERS
    )


def test_python_and_virtualenv_runtime_binding_and_policies(
    tmp_path, monkeypatch
):
    """Tests op_kwargs, execution_timeout, retries, and Jinja preservation."""
    (tmp_path / "helper.py").write_text(
        "def fn(**kw): return kw\n", encoding="utf-8"
    )
    tasks = _run_pipeline_pre_execute(
        tmp_path,
        monkeypatch,
        """\
        - python:
            name: py_step
            executionTimeout: "${parameters.timeout}"
            mainFilePath: helper.py
            pythonCallable: fn
            opKwargs: {dt: "{{ ds }}", n: "${parameters.limit}"}
            engine: {local: {}}
        - python:
            name: venv_step
            mainFilePath: helper.py
            pythonCallable: fn
            opKwargs: {n: "${parameters.limit + 1}"}
            environment: {requirements: {inline: {list: [six]}}}
            engine: {local: {}}
        """,
        defaults_yaml="""\
        projectId: "${parameters.proj}"
        location: "${parameters.def_loc}"
        retryPolicy:
          maxRetries: 3
          fixedDelay: {retryDelay: "30s"}
        """,
        parameters_yaml="""\
        limit: {type: number, default: 20}
        timeout: {type: string, default: 45s}
        """,
    )
    assert tasks["py_step"].op_kwargs == {"dt": "2026-10-22", "n": 20}
    assert tasks["py_step"].execution_timeout == dt.timedelta(seconds=45)
    assert tasks["py_step"].retries == 3
    assert tasks["py_step"].retry_delay == dt.timedelta(seconds=30)
    assert tasks["venv_step"].op_kwargs == {"n": 21}


def test_bigquery_sql_runtime_binding_interpolates_params_and_inline_query(
    tmp_path, monkeypatch
):
    """Tests BQ SQL file params, inline dynamic query, labels, and Jinja preservation."""
    (tmp_path / "report.sql").write_text(
        "SELECT @dt FROM `${proj}.${dataset}.${tbl}_${dt}` WHERE d = '{{ ds }}'",
        encoding="utf-8",
    )
    tasks = _run_pipeline_pre_execute(
        tmp_path,
        monkeypatch,
        """\
        - airflowTask:
            name: upstream
            operatorClass: airflow.operators.empty.EmptyOperator
        - sql:
            name: bq_file
            dependsOn: [upstream]
            query: {path: report.sql}
            labels: {run_dt: "{{ ds_nodash }}", tbl: "${parameters.tbl}"}
            params:
              dt: "{{ ds }}"
              proj: static-p
              dataset: "${outputs.upstream.value.dataset}"
              tbl: "${parameters.tbl}"
            engine:
              bigquery:
                location: EU
                impersonationChain: "${parameters.sas}"
                destinationTable: "${parameters.proj + '.ds.' + parameters.tbl}"
        - sql:
            name: bq_inline
            query: {inline: "SELECT * FROM `${tbl}` LIMIT 5"}
            params: {tbl: "${parameters.tbl}"}
            engine: {bigquery: {}}
        """,
        parameters_yaml='sas: {type: array, default: ["sa1@p.iam.gserviceaccount.com"]}\n',
        xcoms={
            "upstream": {"value": {"dataset": "analytics_prod"}, "metadata": {}}
        },
    )
    bq = tasks["bq_file"]
    assert (bq.project_id, bq.location) == ("resolved-proj", "EU")
    assert bq.impersonation_chain == ["sa1@p.iam.gserviceaccount.com"]
    assert (
        bq.configuration["query"]["query"]
        == "SELECT @dt FROM `static-p.analytics_prod.orders_2026-10-22` WHERE d = '2026-10-22'"
    )
    qp = {
        p["name"]: p["parameterValue"]["value"]
        for p in bq.configuration["query"]["queryParameters"]
    }
    assert qp["dt"] == "2026-10-22"
    assert qp["tbl"] == "orders"
    assert bq.configuration["query"]["destinationTable"] == {
        "projectId": "resolved-proj",
        "datasetId": "ds",
        "tableId": "orders",
    }
    assert bq.configuration["labels"]["run_dt"] == "20261022"
    assert bq.configuration["labels"]["tbl"] == "orders"
    assert (
        tasks["bq_inline"].configuration["query"]["query"]
        == "SELECT * FROM `orders` LIMIT 5"
    )


def test_dataproc_serverless_pyspark_and_notebook_runtime_binding(
    tmp_path, monkeypatch
):
    """Tests Dataproc Serverless PySpark args/stagingBucket and Notebook JSON params."""
    (tmp_path / "svl.yaml").write_text(
        "definition: {runtimeConfig: {version: '2.2'}}", encoding="utf-8"
    )
    tasks = _run_pipeline_pre_execute(
        tmp_path,
        monkeypatch,
        """\
        - pyspark:
            name: dp_ps
            mainFilePath: gs://code-bkt/job.py
            stagingBucket: "${'stage-' + parameters.tbl}"
            params: {dt: "{{ ds }}", env: "${parameters.tbl}"}
            engine:
              dataprocServerless:
                impersonationChain: "${parameters.sas}"
                resourceProfile: {path: svl.yaml}
        - notebook:
            name: dp_nb
            mainFilePath: gs://code-bkt/nb.ipynb
            stagingBucket: stage-bkt
            outputUriPrefix: "${'gs://out-' + parameters.tbl + '/runs/'}"
            params: {dt: "{{ ds }}", k: "${parameters.tbl}"}
            engine:
              dataprocServerless:
                location: "${parameters.def_loc}"
                resourceProfile: {path: svl.yaml}
        """,
        parameters_yaml='sas: {type: array, default: ["sa1@p.iam.gserviceaccount.com"]}\n',
    )
    ps_args = tasks["dp_ps"].batch["pyspark_batch"]["args"]
    assert len(ps_args) == 4
    assert dict(zip(ps_args[::2], ps_args[1::2])) == {
        "--dt": "2026-10-22",
        "--env": "orders",
    }
    assert (
        tasks["dp_ps"].batch["environment_config"]["execution_config"][
            "staging_bucket"
        ]
        == "stage-orders"
    )
    assert tasks["dp_nb"].region == "europe-west1"
    assert (
        tasks["dp_nb"].batch["pyspark_batch"]["args"][1]
        == "gs://out-orders/runs"
    )
    assert tasks["dp_nb"].batch["pyspark_batch"]["args"][2] == "run_2026_01"
    assert json.loads(tasks["dp_nb"].batch["pyspark_batch"]["args"][3]) == {
        "dt": "2026-10-22",
        "k": "orders",
    }


def test_dataproc_gce_existing_and_ephemeral_runtime_binding(
    tmp_path, monkeypatch
):
    """Tests Dataproc GCE existing SQL and ephemeral create/submit/delete tasks."""
    (tmp_path / "gce.yaml").write_text(
        "definition: {config: {gceClusterConfig: {zoneUri: us-central1-a}}}",
        encoding="utf-8",
    )
    tasks = _run_pipeline_pre_execute(
        tmp_path,
        monkeypatch,
        """\
        - sql:
            name: dp_gce_sql
            query: {inline: "SELECT 1"}
            params: {tbl: "${parameters.tbl}"}
            engine:
              dataprocOnGce:
                existingCluster:
                  clusterName: "${'cl-' + parameters.tbl}"
                  projectId: "${parameters.proj}"
                  location: us-central1
        - pyspark:
            name: dp_eph
            mainFilePath: gs://code-bkt/job.py
            stagingBucket: "${'eph-bkt-' + parameters.tbl}"
            engine:
              dataprocOnGce:
                ephemeralCluster:
                  clusterName: "${'eph-' + parameters.tbl}"
                  resourceProfile: {path: gce.yaml}
        """,
    )
    assert tasks["dp_gce_sql"].job["placement"]["cluster_name"] == "cl-orders"
    assert (
        tasks["dp_gce_sql"].job["spark_sql_job"]["script_variables"]["tbl"]
        == "orders"
    )
    assert tasks["dp_eph.dp_eph_create_cluster"].cluster_name == "eph-orders"
    assert (
        tasks["dp_eph.dp_eph_create_cluster"].cluster_config["config_bucket"]
        == "eph-bkt-orders"
    )
    assert (
        tasks["dp_eph.dp_eph_submit_job"].job["placement"]["cluster_name"]
        == "eph-orders"
    )
    assert tasks["dp_eph.dp_eph_delete_cluster"].cluster_name == "eph-orders"


def test_bigquery_dts_start_and_sensor_runtime_binding(tmp_path, monkeypatch):
    """Tests BQ DTS requestedRunTime, requestedTimeRange, and sensor run_id preservation."""
    tasks = _run_pipeline_pre_execute(
        tmp_path,
        monkeypatch,
        """\
        - dataIngestion:
            name: dts_run
            bigqueryDts:
              transferConfigId: "${'cfg_' + parameters.tbl}"
              requestedRunTime: "${run.trigger_time}"
        - dataIngestion:
            name: dts_rng
            bigqueryDts:
              transferConfigId: cfg_static
              requestedTimeRange: {startTime: "${run.trigger_time}"}
        """,
        post_render=lambda t: setattr(
            t["dts_run.dts_run_sensor"], "run_id", "dts_run_99"
        ),
    )
    assert tasks["dts_run.dts_run_start"].transfer_config_id == "cfg_orders"
    assert tasks["dts_run.dts_run_start"].requested_run_time == {
        "seconds": 1792670400
    }
    assert tasks["dts_run.dts_run_start"].requested_time_range is None
    assert (
        tasks["dts_run.dts_run_sensor"].transfer_config_id,
        tasks["dts_run.dts_run_sensor"].run_id,
    ) == ("cfg_orders", "dts_run_99")
    assert tasks["dts_rng.dts_rng_start"].requested_time_range == {
        "start_time": {"seconds": 1792670400},
        "end_time": None,
    }
    assert tasks["dts_rng.dts_rng_start"].requested_run_time is None


def test_dbt_and_dataform_local_and_service_runtime_binding(
    tmp_path, monkeypatch
):
    """Tests dbt invocations/output_gcs_uri and Dataform local shell & service tasks."""
    (tmp_path / "dbt_dir").mkdir()
    (tmp_path / "df_dir").mkdir()
    tasks = _run_pipeline_pre_execute(
        tmp_path,
        monkeypatch,
        """\
        - pipeline:
            name: dbt_step
            params: {env: "${parameters.tbl}"}
            framework:
              dbt:
                airflowWorker:
                  projectDirectoryPath: dbt_dir
                  selectModels: "${parameters.models}"
        - pipeline:
            name: df_local
            labels: {team: "{{ var.value.team }}", tbl: "${parameters.tbl}"}
            params: {dt: "{{ ds }}", tbl: "${parameters.tbl}"}
            framework:
              dataform:
                airflowWorker: {projectDirectoryPath: df_dir}
        - pipeline:
            name: df_svc
            framework:
              dataform:
                dataformService:
                  repositoryId: "repo_{{ ds_nodash }}"
                  workflowInvocation:
                    compilationResult: "${'comp/' + parameters.proj}"
        """,
        parameters_yaml="models: {type: array, default: [m_orders]}\n",
    )
    assert tasks["dbt_step"].op_kwargs["invocations"][0]["select"] == [
        "m_orders"
    ]
    assert tasks["dbt_step"].op_kwargs["params"] == {"env": "orders"}
    assert "output_gcs_uri" in tasks["dbt_step"].op_kwargs
    assert "--job-label=team=analytics" in tasks["df_local"].arguments
    assert "--job-label=tbl=orders" in tasks["df_local"].arguments
    assert "--var=dt=2026-10-22" in tasks["df_local"].arguments
    assert "--var=tbl=orders" in tasks["df_local"].arguments
    assert "team=analytics" not in tasks["df_local"].arguments[0]
    assert "dt=2026-10-22" not in tasks["df_local"].arguments[0]
    assert (tasks["df_svc"].project_id, tasks["df_svc"].repository_id) == (
        "resolved-proj",
        "repo_20261022",
    )
    assert (
        tasks["df_svc"].workflow_invocation["compilation_result"]
        == "comp/resolved-proj"
    )


def test_dbt_knowledge_catalog_dynamic_defaults_runtime_binding(
    tmp_path, monkeypatch
):
    """Tests dbt knowledge_catalog resolves dynamic defaults.projectId/location and preserves run_id."""
    (tmp_path / "dbt_dir").mkdir()
    tasks = _run_pipeline_pre_execute(
        tmp_path,
        monkeypatch,
        """\
        - pipeline:
            name: dbt_kc_defaults
            framework:
              dbt:
                airflowWorker:
                  projectDirectoryPath: dbt_dir
                knowledgeCatalog:
                  entryGroup: my-dbt-group
        - pipeline:
            name: dbt_kc_overrides
            framework:
              dbt:
                airflowWorker:
                  projectDirectoryPath: dbt_dir
                knowledgeCatalog:
                  entryGroup: custom-dbt-group
                  projectId: custom-proj
                  location: us-east1
                  storageUri: gs://custom-bkt/imports
        """,
    )
    kc_defaults_kwargs = tasks["dbt_kc_defaults"].op_kwargs
    output_gcs_uri = kc_defaults_kwargs["output_gcs_uri"]
    assert "run_2026_01" in output_gcs_uri
    assert "{{ run_id }}" not in output_gcs_uri
    assert kc_defaults_kwargs["knowledge_catalog"] == {
        "project_id": "resolved-proj",
        "location": "europe-west1",
        "entry_group": "my-dbt-group",
        "storage_uri": f"{output_gcs_uri.rstrip('/')}/dataplex_metadata/",
        "aspects_only": False,
        "skip_bigquery_link": False,
        "include_entry_links": True,
        "async_mode": True,
    }

    kc_override = tasks["dbt_kc_overrides"].op_kwargs["knowledge_catalog"]
    assert kc_override["project_id"] == "custom-proj"
    assert kc_override["location"] == "us-east1"
    assert kc_override["storage_uri"] == "gs://custom-bkt/imports/"


def test_dbt_kpo_runtime_binding(tmp_path, monkeypatch):
    """Tests KPO dbt resolves dynamic params & defaults for KC/OL and preserves Jinja."""
    tasks = _run_pipeline_pre_execute(
        tmp_path,
        monkeypatch,
        """\
        - pipeline:
            name: dbt_kpo_kc_ol
            params: {env: "${parameters.tbl}", run_date: "{{ ds }}"}
            framework:
              dbt:
                isolated:
                  projectDirectoryPath: "gs://dbt-bkt/projects/{{ ds }}"
                  customImageUri: "gcr.io/my-proj/dbt:{{ ds_nodash }}"
                  resources:
                    cpu: "500m"
                    memory: "1Gi"
                invocations:
                  - command: build
                    select: ["model_{{ ds_nodash }}"]
                    target: "tgt_{{ ds_nodash }}"
                    vars: {team: "{{ var.value.team }}"}
                knowledgeCatalog:
                  entryGroup: my-kpo-group
                lineage:
                  enabled: true
        - pipeline:
            name: dbt_kpo_kc_defaults_only
            executionTimeout: "${parameters.kpo_timeout}"
            framework:
              dbt:
                isolated:
                  projectDirectoryPath: "gs://dbt-bkt/projects/{{ ds }}"
                  customImageUri: "gcr.io/my-proj/dbt:{{ ds_nodash }}"
                invocations:
                  - command: run
                    select: ["kc_only_{{ ds_nodash }}"]
                    vars: {dt: "{{ ds }}"}
                knowledgeCatalog:
                  entryGroup: defaults-kc-group
        - pipeline:
            name: dbt_kpo_kc_override
            framework:
              dbt:
                isolated:
                  projectDirectoryPath: gs://dbt-bkt/project_override
                  customImageUri: gcr.io/my-proj/dbt:latest
                knowledgeCatalog:
                  entryGroup: custom-group
                  projectId: custom-kc-proj
                  location: asia-east1
                  storageUri: gs://custom-kc-bkt/meta
        - pipeline:
            name: dbt_kpo_ol_defaults_only
            framework:
              dbt:
                isolated:
                  projectDirectoryPath: "gs://dbt-bkt/projects/{{ ds }}"
                  customImageUri: "gcr.io/my-proj/dbt:{{ ds_nodash }}"
                invocations:
                  - command: run
                    select: ["defaults_{{ ds_nodash }}"]
                lineage:
                  enabled: true
        """,
        parameters_yaml='kpo_timeout: {type: string, default: "300s"}\n',
    )
    kpo_task = tasks["dbt_kpo_kc_ol"]
    env_map = {e.name: e.value for e in kpo_task.env_vars}
    assert kpo_task.image == "gcr.io/my-proj/dbt:20261022"
    assert kpo_task.container_resources.requests == {
        "cpu": "500m",
        "memory": "1Gi",
    }
    assert kpo_task.container_resources.limits == {
        "cpu": "500m",
        "memory": "1Gi",
    }
    assert env_map["DBT_PROJECT_GCS_PATH"] == "gs://dbt-bkt/projects/2026-10-22"
    output_gcs_uri = env_map["DBT_OUTPUT_GCS_URI"]
    assert "run_2026_01" in output_gcs_uri
    assert output_gcs_uri.endswith("/")
    assert "{{ run_id }}" not in output_gcs_uri
    assert (
        env_map["DBT_KC_STORAGE_URI"]
        == f"{output_gcs_uri.rstrip('/')}/dataplex_metadata/"
    )
    assert env_map["DBT_KC_PROJECT_ID"] == "resolved-proj"
    assert env_map["DBT_KC_LOCATION"] == "europe-west1"
    assert env_map["DBT_KC_ENTRY_GROUP"] == "my-kpo-group"
    assert env_map["OPENLINEAGE_NAMESPACE"] == "test-runtime-binding"
    assert env_map["OPENLINEAGE_DBT_LOGGING"] == "WARNING"
    assert env_map["OPENLINEAGE__TRANSPORT__TYPE"] == "gcplineage"
    assert env_map["OPENLINEAGE__TRANSPORT__PROJECT_ID"] == "resolved-proj"
    assert env_map["OPENLINEAGE__TRANSPORT__LOCATION"] == "europe-west1"
    assert json.loads(env_map["DBT_KC_FLAGS"]) == [
        "--quiet",
        "--no-include-entry-links",
        "--async",
    ]
    assert env_map["DBT_INV_0_VAR_env"] == "orders"
    assert env_map["DBT_INV_0_VAR_run_date"] == "2026-10-22"
    assert env_map["DBT_INV_0_VAR_team"] == "analytics"
    plan = json.loads(env_map["DBT_KPO_PLAN"])
    assert plan == [
        {
            "arg_count": 14,
            "extra_args_count": 0,
            "vars": {
                "env": "DBT_INV_0_VAR_env",
                "run_date": "DBT_INV_0_VAR_run_date",
                "team": "DBT_INV_0_VAR_team",
            },
        }
    ]
    assert kpo_task.arguments[1:] == [
        "dbt-ol",
        "build",
        "--project-dir",
        ".",
        "--profiles-dir",
        ".",
        "--target-path",
        "./target",
        "--log-path",
        "./logs",
        "--select",
        "model_20261022",
        "--target",
        "tgt_20261022",
    ]
    assert all("{{" not in arg for arg in kpo_task.arguments)

    kc_defaults_only = tasks["dbt_kpo_kc_defaults_only"]
    kc_def_env = {e.name: e.value for e in kc_defaults_only.env_vars}
    assert kc_defaults_only.execution_timeout == dt.timedelta(seconds=300)
    assert kc_def_env["DBT_KC_PROJECT_ID"] == "resolved-proj"
    assert kc_def_env["DBT_KC_LOCATION"] == "europe-west1"
    assert kc_def_env["DBT_KC_ENTRY_GROUP"] == "defaults-kc-group"
    assert kc_def_env["DBT_INV_0_VAR_dt"] == "2026-10-22"
    assert "kc_only_20261022" in kc_defaults_only.arguments[1:]
    assert all("{{" not in arg for arg in kc_defaults_only.arguments)

    kc_override = tasks["dbt_kpo_kc_override"]
    kc_ovr_env = {e.name: e.value for e in kc_override.env_vars}
    assert kc_ovr_env["DBT_KC_PROJECT_ID"] == "custom-kc-proj"
    assert kc_ovr_env["DBT_KC_LOCATION"] == "asia-east1"
    assert kc_ovr_env["DBT_KC_ENTRY_GROUP"] == "custom-group"
    assert kc_ovr_env["DBT_KC_STORAGE_URI"] == "gs://custom-kc-bkt/meta/"

    ol_defaults_only = tasks["dbt_kpo_ol_defaults_only"]
    ol_env = {e.name: e.value for e in ol_defaults_only.env_vars}
    assert ol_env["OPENLINEAGE_DBT_LOGGING"] == "WARNING"
    assert ol_env["OPENLINEAGE__TRANSPORT__PROJECT_ID"] == "resolved-proj"
    assert ol_env["OPENLINEAGE__TRANSPORT__LOCATION"] == "europe-west1"
    assert ol_defaults_only.arguments[1:3] == ["dbt-ol", "run"]
    assert "defaults_20261022" in ol_defaults_only.arguments[1:]
    assert all("{{" not in arg for arg in ol_defaults_only.arguments)


def test_dbt_kpo_env_and_args_all_invocations():
    """Tests pure build_dbt_kpo_env_and_args across invocation types."""
    base_action = DBTActionModel(
        name="dbt_kpo",
        depends_on=[],
        execution_timeout=None,
        trigger_rule="all_success",
        type="dbt_pipeline",
        engine="dbt",
        execution_mode="isolated",
        params={"env": "prod", "amount": "10", "my-key": "kval"},
        source=DbtIsolatedExecutionModel(
            project_directory_path="gs://bkt/dbt_proj/",
            custom_image_uri="gcr.io/proj/dbt:1.0",
        ),
        invocations=[
            DbtInvocationModel(command="deps"),
            DbtInvocationModel(command="freshness"),
            DbtInvocationModel(
                command="run-operation",
                macro="grant_select",
                args={
                    "role": "analytics",
                    "count": 5,
                    "dry_run": False,
                    "nested": ["a", "{{ ds }}"],
                },
            ),
            DbtInvocationModel(
                command="build",
                select=["model_a", "tag:nightly"],
                exclude=["model_b"],
                vars={"amount": "80"},
                full_refresh=True,
                fail_fast=True,
                threads=4,
                target="prod",
                extra_args=["--store-failures"],
            ),
        ],
    )

    env_vars, arguments = runtime_kwargs.build_dbt_kpo_env_and_args(
        base_action, output_gcs_uri="gs://out-bucket/no-slash"
    )
    assert env_vars["DBT_PROJECT_GCS_PATH"] == "gs://bkt/dbt_proj"
    assert env_vars["DBT_OUTPUT_GCS_URI"] == "gs://out-bucket/no-slash/"
    assert env_vars["DBT_INV_0_VAR_amount"] == "10"
    assert env_vars["DBT_INV_3_VAR_amount"] == "80"
    encoded_key = f"DBT_INV_0_VARX_{b'my-key'.hex()}"
    assert env_vars[encoded_key] == "kval"
    assert env_vars["DBT_INV_2_ARG_0"] == "analytics"
    assert env_vars["DBT_INV_2_ARG_1"] == "a"
    assert env_vars["DBT_INV_2_ARG_2"] == "{{ ds }}"
    assert "{{" not in env_vars["DBT_KPO_PLAN"]

    plan = json.loads(env_vars["DBT_KPO_PLAN"])
    assert len(plan) == 4
    idx = 1
    inv_cmds = []
    for entry in plan:
        inv_cmds.append(arguments[idx : idx + entry["arg_count"]])
        idx += entry["arg_count"]
    assert idx == len(arguments)
    assert inv_cmds[0] == [
        "dbt",
        "deps",
        "--project-dir",
        ".",
        "--profiles-dir",
        ".",
        "--log-path",
        "./logs",
    ]
    assert inv_cmds[1] == [
        "dbt",
        "source",
        "freshness",
        "--project-dir",
        ".",
        "--profiles-dir",
        ".",
        "--target-path",
        "./target",
        "--log-path",
        "./logs",
    ]
    assert inv_cmds[2] == [
        "dbt",
        "run-operation",
        "grant_select",
        "--project-dir",
        ".",
        "--profiles-dir",
        ".",
        "--target-path",
        "./target",
        "--log-path",
        "./logs",
    ]
    assert plan[2]["args"] == {
        "role": None,
        "count": 5,
        "dry_run": False,
        "nested": [None, None],
    }
    assert plan[2]["arg_patches"] == [
        [["role"], "DBT_INV_2_ARG_0"],
        [["nested", 0], "DBT_INV_2_ARG_1"],
        [["nested", 1], "DBT_INV_2_ARG_2"],
    ]
    assert inv_cmds[3] == [
        "dbt",
        "build",
        "--project-dir",
        ".",
        "--profiles-dir",
        ".",
        "--target-path",
        "./target",
        "--log-path",
        "./logs",
        "--select",
        "model_a",
        "tag:nightly",
        "--exclude",
        "model_b",
        "--full-refresh",
        "--fail-fast",
        "--threads",
        "4",
        "--target",
        "prod",
        "--store-failures",
    ]
    assert plan[3]["extra_args_count"] == 1


def test_build_dbt_kpo_env_and_args_rejects_non_isolated():
    """Tests build_dbt_kpo_env_and_args rejects non-isolated source models."""
    action = DBTActionModel(
        name="dbt_local",
        depends_on=[],
        execution_timeout=None,
        trigger_rule="all_success",
        type="dbt_pipeline",
        engine="dbt",
        execution_mode="isolated",
        source=DbtLocalExecutionModel(path="/local"),
    )
    with pytest.raises(TypeError, match="Expected DbtIsolatedExecutionModel"):
        runtime_kwargs.build_dbt_kpo_env_and_args(action)


@pytest.mark.parametrize(
    ("resources", "expected"),
    [
        (ComputeResourcesModel(cpu="500m"), {"cpu": "500m"}),
        (ComputeResourcesModel(memory="1Gi"), {"memory": "1Gi"}),
        (ComputeResourcesModel(), None),
        (None, None),
    ],
    ids=["cpu_only", "memory_only", "empty", "none"],
)
def test_build_k8s_container_resources(resources, expected):
    """Tests build_k8s_container_resources maps non-empty requests and limits."""
    built = runtime_kwargs.build_k8s_container_resources(resources)
    if expected is None:
        assert built is None
    else:
        assert built is not None
        assert built.requests == expected
        assert built.limits == expected
        assert built.requests is not built.limits


def test_dbt_kpo_openlineage_non_lineage_commands_use_plain_dbt():
    """Tests non-lineage dbt commands use plain dbt when OpenLineage is enabled."""
    action = DBTActionModel(
        name="dbt_kpo_ol",
        depends_on=[],
        execution_timeout=None,
        trigger_rule="all_success",
        type="dbt_pipeline",
        engine="dbt",
        execution_mode="isolated",
        source=DbtIsolatedExecutionModel(
            project_directory_path="gs://bkt/dbt_proj/",
            custom_image_uri="gcr.io/proj/dbt:1.0",
        ),
        lineage=DbtLineageModel(enabled=True, namespace="ol-ns"),
        invocations=[
            DbtInvocationModel(
                command=cmd, macro="m" if cmd == "run-operation" else None
            )
            for cmd in (
                "deps",
                "compile",
                "run-operation",
                "build",
                "freshness",
            )
        ],
    )
    ol_env, ol_args = runtime_kwargs.build_dbt_kpo_env_and_args(action)
    pos, execs = 1, []
    for entry in json.loads(ol_env["DBT_KPO_PLAN"]):
        execs.append(ol_args[pos])
        pos += entry["arg_count"]
    assert execs == ["dbt", "dbt", "dbt", "dbt-ol", "dbt-ol"]


@pytest.mark.parametrize(
    ("lineage_kwargs", "expected_extra"),
    [
        (None, None),
        ({"enabled": False}, None),
        (
            {"enabled": True},
            {
                "OPENLINEAGE_NAMESPACE": "pipe-ns",
                "OPENLINEAGE__TRANSPORT__TYPE": "gcplineage",
                "OPENLINEAGE__TRANSPORT__PROJECT_ID": "def-proj",
                "OPENLINEAGE__TRANSPORT__LOCATION": "def-loc",
            },
        ),
        (
            {
                "enabled": True,
                "namespace": "custom-ns",
                "transport_type": "gcplineage",
                "project_id": "ovr-proj",
                "location": "asia-northeast1",
            },
            {
                "OPENLINEAGE_NAMESPACE": "custom-ns",
                "OPENLINEAGE__TRANSPORT__TYPE": "gcplineage",
                "OPENLINEAGE__TRANSPORT__PROJECT_ID": "ovr-proj",
                "OPENLINEAGE__TRANSPORT__LOCATION": "asia-northeast1",
            },
        ),
        (
            {
                "enabled": True,
                "transport_type": "http",
                "url": "https://marquez.example.com",
                "endpoint": "api/v1/lineage",
            },
            {
                "OPENLINEAGE_NAMESPACE": "pipe-ns",
                "OPENLINEAGE__TRANSPORT__TYPE": "http",
                "OPENLINEAGE__TRANSPORT__URL": "https://marquez.example.com",
                "OPENLINEAGE__TRANSPORT__ENDPOINT": "api/v1/lineage",
            },
        ),
        (
            {
                "enabled": True,
                "namespace": "cfg-ns",
                "config_path": "/etc/ol.yml",
            },
            {
                "OPENLINEAGE_NAMESPACE": "cfg-ns",
                "OPENLINEAGE_CONFIG": "/etc/ol.yml",
            },
        ),
    ],
    ids=[
        "none",
        "disabled",
        "gcp_defaults",
        "gcp_overrides",
        "http",
        "config_path",
    ],
)
def test_build_dbt_kpo_lineage_env_vars_matrix(lineage_kwargs, expected_extra):
    """Tests OpenLineage env var mapping across transports, overrides, and disabled."""
    defaults = types.SimpleNamespace(
        cloudDefault=types.SimpleNamespace(project="def-proj", region="def-loc")
    )
    lineage = (
        DbtLineageModel(**lineage_kwargs)
        if lineage_kwargs is not None
        else None
    )
    expected = (
        {"OPENLINEAGE_DBT_LOGGING": "WARNING", **expected_extra}
        if expected_extra is not None
        else {}
    )
    assert (
        runtime_kwargs._build_dbt_kpo_lineage_env_vars(
            lineage, defaults, default_namespace="pipe-ns"
        )
        == expected
    )


@pytest.mark.parametrize(
    ("transport_type", "match"),
    [
        ("http", "requires 'url'"),
        ("kafka", "Unsupported OpenLineage transport_type"),
    ],
    ids=["http_missing_url", "unsupported_transport"],
)
def test_build_dbt_kpo_lineage_env_vars_errors(transport_type, match):
    """Tests invalid OpenLineage transport configurations raise ValueError."""
    defaults = types.SimpleNamespace(
        cloudDefault=types.SimpleNamespace(project="def-proj", region="def-loc")
    )
    with pytest.raises(ValueError, match=match):
        runtime_kwargs._build_dbt_kpo_lineage_env_vars(
            DbtLineageModel(enabled=True, transport_type=transport_type),
            defaults,
        )


def test_trigger_pipeline_vertex_ai_and_airflow_task_runtime_binding(
    tmp_path, monkeypatch
):
    """Tests TriggerDagRun conf, Vertex AI actions, and generic airflowTask filtering."""
    tasks = _run_pipeline_pre_execute(
        tmp_path,
        monkeypatch,
        """\
        - airflowTask:
            name: upstream
            operatorClass: airflow.operators.empty.EmptyOperator
        - orchestrationPipeline:
            name: trig_step
            pipelineId: child-pipe
            waitForCompletion: "${parameters.wait}"
            params: {dt: "{{ ds }}", limit: "${parameters.limit}"}
        - ai:
            name: ai_upload
            labels: {env: "${parameters.tbl}"}
            agentPlatform:
              modelUpload:
                modelName: "${'mdl-' + parameters.tbl}"
                description: "${'desc-' + parameters.tbl}"
                modelArtifactUri: gs://bkt/model
                servingContainerImageUri: gcr.io/p/srv:latest
                impersonationChain: "${parameters.sas}"
        - ai:
            name: ai_batch
            agentPlatform:
              batchInference:
                jobDisplayName: "job_{{ ds_nodash }}"
                modelName: "${'projects/' + parameters.proj + '/models/m1'}"
                gcsSource: ["gs://bkt/in.jsonl"]
                gcsDestinationPrefix: gs://bkt/out
        - airflowTask:
            name: af_dyn
            dependsOn: [upstream]
            operatorClass: airflow.operators.empty.EmptyOperator
            params: "${outputs.upstream.value.af_params}"
        """,
        parameters_yaml="""\
        limit: {type: number, default: 20}
        wait: {type: boolean, default: true}
        sas: {type: array, default: ["sa1@p.iam.gserviceaccount.com"]}
        """,
        xcoms={
            "upstream": {
                "value": {
                    "af_params": {"doc": "resolved-doc", "task_id": "ignored"}
                },
                "metadata": {},
            }
        },
    )
    assert tasks["trig_step"].wait_for_completion is True
    assert tasks["trig_step"].conf == {"dt": "2026-10-22", "limit": 20}
    assert tasks["ai_upload"].model["display_name"] == "mdl-orders"
    assert tasks["ai_upload"].model["description"] == "desc-orders"
    assert tasks["ai_upload"].model["labels"]["env"] == "orders"
    assert tasks["ai_upload"].impersonation_chain == [
        "sa1@p.iam.gserviceaccount.com"
    ]
    assert (
        tasks["ai_batch"].job_display_name,
        tasks["ai_batch"].model_name,
    ) == ("job_20261022", "projects/resolved-proj/models/m1")
    assert (tasks["af_dyn"].doc, tasks["af_dyn"].task_id) == (
        "resolved-doc",
        "af_dyn",
    )


@SKIP_IF_NO_CUSTOM_JOB
def test_vertex_ai_custom_job_runtime_binding(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tests runtime binding for Vertex AI createAndRunCustomJob action."""
    tasks = _run_pipeline_pre_execute(
        tmp_path,
        monkeypatch,
        """\
        - ai:
            name: ai_custom
            labels: {env: "${parameters.tbl}"}
            agentPlatform:
              createAndRunCustomJob:
                impersonationChain: "${parameters.sas}"
                customJob:
                  displayName: train
                  jobSpec:
                    workerPoolSpecs:
                      - machineSpec: {machineType: n1-standard-4}
                        replicaCount: 1
                        containerSpec:
                          imageUri: "${'gcr.io/' + parameters.proj + '/train'}"
        """,
        parameters_yaml="""\
        sas: {type: array, default: ["sa1@p.iam.gserviceaccount.com"]}
        """,
    )

    assert (
        tasks["ai_custom"].custom_job["job_spec"]["worker_pool_specs"][0][
            "container_spec"
        ]["image_uri"]
        == "gcr.io/resolved-proj/train"
    )
    assert tasks["ai_custom"].custom_job["labels"]["env"] == "orders"


def test_runtime_kwargs_helpers_edge_cases():
    """Tests helper edge cases for map alignment, vars parsing, and unknown AI type."""
    assert runtime_kwargs._align_map_order(
        {"b": 1, "a": 2}, {"a": 20, "c": 30, "b": 10}
    ) == {
        "b": 10,
        "a": 20,
        "c": 30,
    }
    assert list(
        runtime_kwargs._align_map_order(
            {"b": 1, "a": 2}, {"a": 20, "c": 30, "b": 10}
        )
    ) == ["b", "a", "c"]
    assert runtime_kwargs._align_map_order({"a": 1}, None) == {}
    unknown_ai = types.SimpleNamespace(ai_action_type="unknown", config=None)
    kwargs_context = runtime_kwargs.RuntimeKwargsContext(
        operator=None,
        base_action=unknown_ai,
        task_role="main",
        action_paths=set(),
        is_resolved=True,
        run_id="r1",
    )
    assert runtime_kwargs.ai_kwargs(unknown_ai, None, kwargs_context) == {}  # type: ignore[arg-type]

    # interpolate_bq_query_params no-op, falsy/non-mapping values, non-mutation, and DDL
    assert sql_validator.interpolate_bq_query_params(None) is None
    no_placeholder_cfg = {"query": {"query": "SELECT 1"}}
    assert (
        sql_validator.interpolate_bq_query_params(no_placeholder_cfg)
        is no_placeholder_cfg
    )
    no_params_cfg = {"query": {"query": "SELECT `${tbl}`"}}
    assert (
        sql_validator.interpolate_bq_query_params(no_params_cfg)
        is no_params_cfg
    )
    unmatched_cfg = {
        "query": {
            "query": "SELECT `${other}`",
            "queryParameters": [
                {"name": "tbl", "parameterValue": {"value": "orders"}}
            ],
        }
    }
    assert (
        sql_validator.interpolate_bq_query_params(unmatched_cfg)
        is unmatched_cfg
    )
    mixed_cfg = {
        "query": {
            "query": (
                "${stmt} TABLE `${keep}` `${bad}` "
                "`tbl_${zero}` `tbl_${flag}` `tbl_${empty}`"
            ),
            "writeDisposition": "WRITE_TRUNCATE",
            "createDisposition": "CREATE_IF_NEEDED",
            "queryParameters": [
                {"name": "stmt", "parameterValue": {"value": "create"}},
                {"name": "keep", "parameterValue": None},
                {"name": "bad", "parameterValue": "invalid"},
                {"name": "zero", "parameterValue": {"value": 0}},
                {"name": "flag", "parameterValue": {"value": False}},
                {"name": "empty", "parameterValue": {"value": ""}},
            ],
        }
    }
    updated_cfg = sql_validator.interpolate_bq_query_params(mixed_cfg)
    assert updated_cfg is not mixed_cfg
    assert (
        mixed_cfg["query"]["query"] == "${stmt} TABLE `${keep}` `${bad}` "
        "`tbl_${zero}` `tbl_${flag}` `tbl_${empty}`"
    )
    assert (
        updated_cfg["query"]["query"]
        == "create TABLE `${keep}` `${bad}` `tbl_0` `tbl_False` `tbl_`"
    )
    assert "writeDisposition" not in updated_cfg["query"]
    assert "createDisposition" not in updated_cfg["query"]


def test_dataform_vars_dashes_notebook_bad_json_and_param_preserving(
    tmp_path, monkeypatch
):
    """Tests Dataform '--' vars, Notebook JSON error, map key additions, and builder wiring."""
    import pytest

    from orchestration_pipelines_lib.utils import runtime_resolver

    (tmp_path / "df_dir").mkdir()
    (tmp_path / "svl.yaml").write_text(
        "definition: {runtimeConfig: {version: '2.2'}}", encoding="utf-8"
    )
    tasks = _run_pipeline_pre_execute(
        tmp_path,
        monkeypatch,
        """\
        - pipeline:
            name: df_bound
            labels: {note: "lbl_note"}
            params: {msg: "{{ ds }} --extra", tbl: "${parameters.tbl}"}
            framework:
              dataform:
                airflowWorker: {projectDirectoryPath: df_dir}
        - pipeline:
            name: df_unbound_params
            executionTimeout: "${parameters.timeout}"
            params: {msg: "{{ ds }} --keep"}
            framework:
              dataform:
                airflowWorker: {projectDirectoryPath: df_dir}
        - sql:
            name: bq_add_key
            query: {inline: "SELECT @dt, @extra"}
            params: {dt: "{{ ds }}"}
            dynamicBindings: {"params.extra": "${parameters.tbl}"}
            engine: {bigquery: {}}
        - pyspark:
            name: ps_add_key
            mainFilePath: gs://code-bkt/job.py
            stagingBucket: stage-bkt
            params: {dt: "{{ ds }}"}
            dynamicBindings: {"params.extra": "${parameters.tbl}"}
            engine:
              dataprocServerless:
                resourceProfile: {path: svl.yaml}
        """,
        parameters_yaml="timeout: {type: string, default: 90s}\n",
        # Reset global kwargs builder after DAG generation to prove task-level wiring works.
        post_render=lambda _t: (
            runtime_resolver.register_operator_kwargs_builder(None)
        ),
    )
    assert dataform_validator.parse_local_dataform_vars(
        tasks["df_bound"].arguments
    ) == {"msg": "2026-10-22 --extra", "tbl": "orders"}
    assert "--var=msg=2026-10-22 --keep" in tasks["df_unbound_params"].arguments
    assert "2026-10-22 --keep" not in tasks["df_unbound_params"].arguments[0]
    assert tasks["df_unbound_params"].execution_timeout == dt.timedelta(
        seconds=90
    )

    bq_qp = {
        p["name"]: p["parameterValue"]["value"]
        for p in tasks["bq_add_key"].configuration["query"]["queryParameters"]
    }
    assert bq_qp == {"dt": "2026-10-22", "extra": "orders"}

    ps_args = tasks["ps_add_key"].batch["pyspark_batch"]["args"]
    assert dict(zip(ps_args[::2], ps_args[1::2])) == {
        "--dt": "2026-10-22",
        "--extra": "orders",
    }

    with pytest.raises(
        ValueError,
        match="Failed to parse rendered notebook params JSON.*nb_bad",
    ):
        _run_pipeline_pre_execute(
            tmp_path,
            monkeypatch,
            """\
            - notebook:
                name: nb_bad
                mainFilePath: gs://code-bkt/nb.ipynb
                stagingBucket: stage-bkt
                params: {raw: "{{ ds }}", k: "${parameters.tbl}"}
                engine:
                  dataprocServerless:
                    resourceProfile: {path: svl.yaml}
            """,
            post_render=lambda t: (
                t["nb_bad"]
                .batch["pyspark_batch"]["args"]
                .__setitem__(3, "{invalid-json")
            ),
        )


@pytest.mark.parametrize(
    "bad_dest",
    [
        "short.ds.tbl",
        f"{'a' * 31}.ds.tbl",
        "My-Proj.ds.tbl",
        "my_proj.ds.tbl",
        "1my-proj.ds.tbl",
        "my-proj-.ds.tbl",
        "bad_proj.{{ ds_nodash }}.orders",
        "my-proj.my-ds.tbl",
        "my-proj.ds--2.tbl",
        "my-proj.ds;DROP.tbl",
        "my-proj.ds\n.tbl",
        f"my-proj.{'a' * 1025}.tbl",
        "my-proj.ds.tbl;DROP",
        "my-proj.ds.evil`tbl",
        "my-proj.ds.tbl\n",
        "my-proj.ds.   ",
        f"my-proj.ds.{'a' * 1025}",
        f"my-proj.ds.{'é' * 513}",
        "my-proj.ds.orders$",
        "my-proj.ds.orders$bad",
        "my-proj.ds.$20260101",
        "my-proj.ds.orders$2026$1",
        ":my-proj.ds.tbl",
        "-bad:my-proj.ds.tbl",
        "bad-:my-proj.ds.tbl",
        "s3ns:short.ds.tbl",
        f"{'1' * 21}.ds.tbl",
    ],
)
def test_build_bq_configuration_rejects_malformed_destination_table(
    bad_dest: str,
) -> None:
    """Rejects unsafe characters or oversize segments in destinationTable."""
    with pytest.raises(ValueError):
        runtime_kwargs.build_bq_configuration("SELECT 1", None, None, bad_dest)


@pytest.mark.parametrize(
    "valid_dest",
    [
        "my--proj.my_ds.orders",
        "abcdef.Analytics_2026.orders",
        f"{'a' * 30}.{'b' * 1024}.{'c' * 1024}",
        "my-proj.my_ds.my--tbl",
        "my-proj.my_ds.-leading-trailing-",
        "my-proj.my_ds.table 01",
        "my-proj.my_ds.étudiant-01",
        "my-proj.my_ds.ग्राहक",
        "my-proj.my_ds.00_お客様",
        "my-proj.my_ds.orders$20260101",
        "my-proj.my_ds.orders$__NULL__",
        "my-proj.my_ds.orders$__UNPARTITIONED__",
        "my-proj.my_ds.orders$-100",
        "s3ns:my-project.my_ds.orders",
        "u-s3p:my-proj.my_ds.orders",
        "123456789012.my_ds.orders",
    ],
)
def test_build_bq_configuration_allows_valid_destination_table(
    valid_dest: str,
) -> None:
    """Accepts valid GCP project, dataset, and BigQuery table IDs."""
    project_id, dataset_id, table_id = valid_dest.split(".")

    cfg = runtime_kwargs.build_bq_configuration(
        "SELECT 1", None, None, valid_dest
    )

    assert cfg["query"]["destinationTable"] == {
        "projectId": project_id,
        "datasetId": dataset_id,
        "tableId": table_id,
    }


@pytest.mark.parametrize(
    "unclosed_dest",
    [
        "my-proj.my_ds.{{ unclosed.extra",
        "my-proj.my_ds.{{ unclosed",
        "my-proj.{% if params.prod.x",
        "{# unclosed.my_ds.orders",
    ],
)
def test_build_bq_configuration_rejects_unclosed_jinja_destination_table(
    unclosed_dest: str,
) -> None:
    """Rejects unclosed Jinja blocks in destinationTable."""
    with pytest.raises(ValueError, match="Unclosed Jinja template"):
        runtime_kwargs.build_bq_configuration(
            "SELECT 1", None, None, unclosed_dest
        )


@pytest.mark.parametrize(
    "dataset_expr",
    [
        "{{ ds_nodash }}",
        "{{ dag_run.conf.dataset }}",
        "{% if params.prod %}prod_ds{% else %}dev_ds{% endif %}",
        "{% if ds %}prod_ds{% else %}dev_ds{% endif %}",
        "{# target.dataset #}analytics_ds",
        "{%- if params.prod -%}prod_ds{%- else -%}dev_ds{%- endif -%}",
    ],
)
def test_build_bq_configuration_defers_jinja_destination_part(
    dataset_expr: str,
) -> None:
    """Defers validation for destinationTable parts containing Jinja."""
    destination_table = f"my-proj.{dataset_expr}.orders"

    cfg = runtime_kwargs.build_bq_configuration(
        "SELECT 1", None, None, destination_table
    )

    assert cfg["query"]["destinationTable"] == {
        "projectId": "my-proj",
        "datasetId": dataset_expr,
        "tableId": "orders",
    }


def test_notebook_output_uri_prefix_gce_fallback_jinja_and_validation(
    tmp_path, monkeypatch
):
    """Tests Notebook outputUriPrefix across GCE modes, empty fallback, Jinja, and invalid URIs."""
    (tmp_path / "svl.yaml").write_text(
        "definition: {runtimeConfig: {version: '2.2'}}", encoding="utf-8"
    )
    (tmp_path / "gce.yaml").write_text(
        "definition: {config: {gceClusterConfig: {zoneUri: us-central1-a}}}",
        encoding="utf-8",
    )
    tasks = _run_pipeline_pre_execute(
        tmp_path,
        monkeypatch,
        """\
        - airflowTask:
            name: upstream
            operatorClass: airflow.operators.empty.EmptyOperator
        - notebook:
            name: nb_gce_existing
            dependsOn: [upstream]
            mainFilePath: gs://code-bkt/nb.ipynb
            outputUriPrefix: "${outputs.upstream.value.prefix}"
            engine:
              dataprocOnGce:
                existingCluster: {clusterName: c1, location: us-central1}
        - notebook:
            name: nb_gce_ephemeral
            mainFilePath: gs://code-bkt/nb.ipynb
            outputUriPrefix: "${'gs://' + parameters.proj + '/eph/'}"
            engine:
              dataprocOnGce:
                ephemeralCluster:
                  clusterName: eph-c1
                  resourceProfile: {path: gce.yaml}
        - notebook:
            name: nb_empty_fallback
            mainFilePath: gs://code-bkt/nb.ipynb
            outputUriPrefix: "${parameters.empty_prefix}"
            engine:
              dataprocServerless: {resourceProfile: {path: svl.yaml}}
        - notebook:
            name: nb_static_jinja_dyn_params
            dependsOn: [upstream]
            mainFilePath: gs://code-bkt/nb.ipynb
            outputUriPrefix: "gs://static-bkt/{{ ds }}/nb/"
            params: "${outputs.upstream.value.nb_params}"
            engine:
              dataprocServerless: {resourceProfile: {path: svl.yaml}}
        """,
        parameters_yaml='empty_prefix: {type: string, default: ""}\n',
        xcoms={
            "upstream": {
                "value": {
                    "prefix": "gs://upstream-bkt/archived///",
                    "nb_params": {"k": "v"},
                },
                "metadata": {},
            }
        },
    )
    assert (
        tasks["nb_gce_existing"].job["pyspark_job"]["args"][1]
        == "gs://upstream-bkt/archived"
    )
    assert (
        tasks["nb_gce_ephemeral.nb_gce_ephemeral_submit_job"].job[
            "pyspark_job"
        ]["args"][1]
        == "gs://resolved-proj/eph"
    )
    assert (
        tasks["nb_empty_fallback"].batch["pyspark_batch"]["args"][1]
        == "composer-bkt"
    )
    jinja_args = tasks["nb_static_jinja_dyn_params"].batch["pyspark_batch"][
        "args"
    ]
    assert jinja_args[1] == "gs://static-bkt/2026-10-22/nb"
    assert jinja_args[2] == "run_2026_01"
    assert json.loads(jinja_args[3]) == {"k": "v"}

    for bad_uri in ("gs://", "not-a-gcs-uri"):
        with pytest.raises(ValueError, match="output_uri_prefix"):
            _run_pipeline_pre_execute(
                tmp_path,
                monkeypatch,
                """\
                - notebook:
                    name: nb_invalid_prefix
                    mainFilePath: gs://code-bkt/nb.ipynb
                    outputUriPrefix: "${parameters.bad}"
                    engine:
                      dataprocServerless: {resourceProfile: {path: svl.yaml}}
                """,
                parameters_yaml=f'bad: {{type: string, default: "{bad_uri}"}}\n',
            )


@pytest.mark.parametrize("with_cel", [False, True])
@pytest.mark.parametrize(
    ("field", "payload", "err_match"),
    [
        ("params", "'; touch /tmp/pwned; '", "param 'k'"),
        ("params", "$(whoami)", "param 'k'"),
        ("params", "`id`", "param 'k'"),
        ("params", "ok | id", "param 'k'"),
        ("params", "ok & id", "param 'k'"),
        ("params", "ok,injected=1", "param 'k'"),
        ("params", "ok\nid", "param 'k'"),
        ("params", "", "param 'k'"),
        ("labels", "'; touch /tmp/pwned; '", "label 'k'"),
        ("labels", "$(whoami)", "label 'k'"),
        ("labels", "`id`", "label 'k'"),
        ("labels", "prod;id", "label 'k'"),
        ("labels", "prod,injected=1", "label 'k'"),
        ("labels", "prod --vars=hacked=1", "label 'k'"),
        ("labels", "prod\nid", "label 'k'"),
        ("labels", "", "label 'k'"),
    ],
)
def test_local_dataform_pre_execute_rejects_malicious_jinja(
    tmp_path,
    monkeypatch,
    with_cel: bool,
    field: str,
    payload: str,
    err_match: str,
):
    """Rejects malicious Airflow Jinja values in params and labels during pre_execute."""
    (tmp_path / "df_dir").mkdir(exist_ok=True)
    cel = ', dyn: "${parameters.tbl}"' if with_cel else ""
    with pytest.raises(ValueError, match=f"Invalid local Dataform {err_match}"):
        _run_pipeline_pre_execute(
            tmp_path,
            monkeypatch,
            f"""\
            - pipeline:
                name: run_dataform
                {field}: {{k: "{{{{ dag_run.conf.v }}}}"{cel}}}
                framework: {{dataform: {{airflowWorker: {{projectDirectoryPath: df_dir}}}}}}
            """,
            dag_run_conf={"v": payload},
            render_real_jinja=True,
        )


@pytest.mark.parametrize(
    "bad_gcs",
    [
        "gs://bkt/a; id",
        "gs://bkt/a b",
        "gs://bkt/*",
        "gs:///",
        "/etc",
        "",
    ],
    ids=[
        "shell_meta",
        "space",
        "glob",
        "empty_bucket_slashes",
        "non_gcs_path",
        "empty",
    ],
)
def test_local_dataform_pre_execute_rejects_bad_gcs_path(
    tmp_path, monkeypatch, bad_gcs
):
    """Rejects unsafe rendered GCS_BUCKET_PATH values during pre_execute."""
    (tmp_path / "df_dir").mkdir(exist_ok=True)
    with pytest.raises(
        ValueError, match="Invalid local Dataform GCS_BUCKET_PATH"
    ):
        _run_pipeline_pre_execute(
            tmp_path,
            monkeypatch,
            """\
            - pipeline:
                name: run_dataform
                framework: {dataform: {airflowWorker: {projectDirectoryPath: df_dir}}}
            """,
            dag_run_conf={"gcs": bad_gcs},
            variables={"dataform_gcs_path": "{{ dag_run.conf.gcs }}"},
            render_real_jinja=True,
        )


def test_local_dataform_pre_execute_happy_path_and_prepare_isolation(
    tmp_path, monkeypatch
):
    """Tests happy path and prepare_for_execution() env_vars non-mutation."""
    (tmp_path / "df_dir").mkdir(exist_ok=True)
    tasks = _run_pipeline_pre_execute(
        tmp_path,
        monkeypatch,
        """\
        - pipeline:
            name: run_dataform
            labels: {env: "{{ dag_run.conf.env }}", tbl: "${parameters.tbl}"}
            params: {msg: "{{ dag_run.conf.msg }}", tbl: "${parameters.tbl}"}
            framework: {dataform: {airflowWorker: {projectDirectoryPath: df_dir}}}
        """,
        dag_run_conf={"env": "prod_1", "msg": "2026-10-22 --ok", "sub": "v1/"},
        variables={
            "dataform_gcs_path": "gs://composer-bkt/{{ dag_run.conf.sub }}"
        },
        render_real_jinja=True,
    )
    task = tasks["run_dataform"]
    assert task.env_vars[0].value == "gs://composer-bkt/v1"
    assert set(task.arguments[2:]) == {
        "--job-label=orchestration_pipeline=true",
        "--job-label=env=prod_1",
        "--job-label=tbl=orders",
        "--var=msg=2026-10-22 --ok",
        "--var=tbl=orders",
    }

    # prepare_for_execution() shallow-copies the operator; pre_execute() must
    # not mutate the original task's shared V1EnvVar instances in place.
    orig_env = task.env_vars
    orig_env[0].value = "gs://composer-bkt/v1/"
    cloned = task.prepare_for_execution()
    assert cloned.env_vars is orig_env
    cloned.pre_execute(
        {
            "dag_run": types.SimpleNamespace(
                conf={"env": "prod_1", "msg": "2026-10-22 --ok"},
                run_id="run_2026_02",
            ),
            "ti": types.SimpleNamespace(xcom_pull=lambda **_: None),
        }
    )
    assert cloned.env_vars is not orig_env
    assert cloned.env_vars[0].value == "gs://composer-bkt/v1"
    assert orig_env[0].value == "gs://composer-bkt/v1/"
