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
"""Unit tests for task utility functions."""

import json
import os
import stat
import subprocess
import types
from dataclasses import replace
from datetime import timedelta
from typing import Any
from unittest.mock import MagicMock, Mock, patch

import pytest
from airflow.models import DAG

from orchestration_pipelines_lib.dag_generator.airflow_adapters.common_utils import (  # noqa: E501
    action_handler_registry,
    dag_utils,
)
from orchestration_pipelines_lib.dag_generator.airflow_adapters.common_utils.retry_resolver import (
    AIRFLOW_3_RETRY_SUPPORTED,
)
from orchestration_pipelines_lib.dag_generator.airflow_adapters.common_utils.task_utils import (  # noqa: E501
    _get_config_or_default,
    _upload_inline_query_to_gcs,
    create_ai_task,
    create_airflow_task,
    create_bq_dts_task,
    create_bq_operation_task,
    create_dataform_task,
    create_dataproc_create_batch_operator_task,
    create_dataproc_operator_task,
    create_dbt_task,
    create_kubernetes_dbt_task,
    create_local_dataform_task,
    create_orchestration_pipeline_trigger_task,
    create_python_script_task,
    create_python_virtualenv_task,
    create_service_dataform_task,
    dataproc_ephemeral_task,
    dataproc_existing_cluster,
    get_action_retry_kwargs,
    get_dataproc_create_batch_inline_sql_operator_class,
    get_dataproc_submit_job_inline_sql_operator_class,
    get_pipeline_metadata,
    wrap_task_creation_error,
)
from orchestration_pipelines_lib.internal_models.actions import (
    AgentPlatformBatchInferenceSpecModel,
    AgentPlatformCreateAndRunCustomJobSpecModel,
    AIActionModel,
    AirflowActionModel,
    BigQueryDtsSpecModel,
    BqOperationActionModel,
    BqOperationConfigurationModel,
    ComputeResourcesModel,
    DataformActionModel,
    DataformServiceModel,
    DataIngestionActionModel,
    DataprocCreateBatchOperatorConfigurationModel,
    DataprocEphemeralConfigurationModel,
    DataprocGceExistingClusterConfigurationModel,
    DataprocOperatorActionModel,
    DBTActionModel,
    DbtInvocationModel,
    DbtIsolatedExecutionModel,
    DbtKnowledgeCatalogModel,
    DbtLineageModel,
    DbtLocalExecutionModel,
    EngineModel,
    FixedDelayStrategyModel,
    OrchestrationPipelineActionModel,
    PythonScriptActionModel,
    PythonScriptConfigurationModel,
    PythonVirtualenvActionModel,
    PythonVirtualenvConfigurationModel,
    ResourceProfile,
    RetryPolicyModel,
)
from orchestration_pipelines_lib.internal_models.converters import (
    v1_model_converter,
)
from orchestration_pipelines_lib.internal_models.pipeline import (
    CloudDefaultsModel,
    DefaultsModel,
    MetaDataModel,
    PipelineModel,
    RunnerType,
)
from orchestration_pipelines_lib.scripts.dbt_wrapper import invoke_dbt
from orchestration_pipelines_lib.utils import file_manager, runtime_resolver
from orchestration_pipelines_lib.utils.runtime_resolver import (
    RuntimeResolutionMixin,
)
from orchestration_pipelines_models.pipeline_v1_model import (
    orchestration_pipeline_builder,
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


def test_get_pipeline_metadata_from_doc_md():
    """Tests retrieving metadata from DAG's doc_md JSON property."""
    import pendulum
    from airflow.models import DAG

    dag_notes = json.dumps(
        {
            "op_bundle": "my_bundle_doc",
            "op_version": "v456",
            "op_pipeline": "my_pipeline_doc",
        }
    )
    test_dag = DAG(
        dag_id="some_dag_id", doc_md=dag_notes, start_date=pendulum.today("UTC")
    )
    bundle_id, version_id, pipeline_id = get_pipeline_metadata(test_dag)
    assert bundle_id == "my_bundle_doc"
    assert version_id == "v456"
    assert pipeline_id == "my_pipeline_doc"


def test_get_pipeline_metadata_no_doc_md_defaults(caplog):
    """Tests get_pipeline_metadata fallback when doc_md is missing."""
    import pendulum
    from airflow.models import DAG

    test_dag_no_doc = DAG(
        dag_id="my_pipeline", start_date=pendulum.today("UTC")
    )
    bundle_id, version_id, pipeline_id = get_pipeline_metadata(test_dag_no_doc)
    assert bundle_id == "unknown_bundle"
    assert version_id == "unknown_version"
    assert pipeline_id == "my_pipeline"
    test_dag_invalid_doc = DAG(
        dag_id="my_pipeline",
        doc_md="not-json",
        start_date=pendulum.today("UTC"),
    )
    with caplog.at_level("WARNING"):
        bundle_id, version_id, pipeline_id = get_pipeline_metadata(
            test_dag_invalid_doc
        )
    assert bundle_id == "unknown_bundle"
    assert version_id == "unknown_version"
    assert pipeline_id == "my_pipeline"
    assert any(
        "Failed to parse 'doc_md' of DAG 'my_pipeline' as JSON" in message
        for message in caplog.messages
    )
    test_dag_non_dict_doc = DAG(
        dag_id="my_pipeline",
        doc_md="[1, 2, 3]",
        start_date=pendulum.today("UTC"),
    )
    with caplog.at_level("WARNING"):
        bundle_id, version_id, pipeline_id = get_pipeline_metadata(
            test_dag_non_dict_doc
        )
    assert bundle_id == "unknown_bundle"
    assert version_id == "unknown_version"
    assert pipeline_id == "my_pipeline"
    assert any(
        "doc_md is not a JSON dictionary" in message
        for message in caplog.messages
    )


@patch("google.cloud.storage.Client")
def test_dataproc_create_batch_inline_sql_operator_execute(
    mock_storage_client_cls,
):
    """Tests operator uploads query to hashed path derived from doc_md."""
    import pendulum
    from airflow.models import DAG

    mock_storage_client = mock_storage_client_cls.return_value
    mock_bucket = MagicMock()
    mock_blob = MagicMock()
    mock_storage_client.bucket.return_value = mock_bucket
    mock_bucket.blob.return_value = mock_blob
    dag_notes = json.dumps(
        {
            "op_bundle": "my_bundle",
            "op_version": "v123",
            "op_pipeline": "my_pipeline",
        }
    )
    test_dag = DAG(
        dag_id="my_bundle__v__v123__my_pipeline",
        doc_md=dag_notes,
        start_date=pendulum.today("UTC").add(days=-1),
        schedule="@daily",
    )
    batch_config = {"spark_sql_batch": {}}
    DataprocCreateBatchInlineSqlOperator = (
        get_dataproc_create_batch_inline_sql_operator_class()
    )
    operator = DataprocCreateBatchInlineSqlOperator(
        task_id="test_action",
        query="SELECT 1;",
        gcs_bucket="my-example-bucket",
        region="us-central1",
        project_id="my-project",
        batch=batch_config,
        dag=test_dag,
    )
    mock_ti = MagicMock()
    mock_ti.try_number = 1
    mock_dag_run = MagicMock()
    mock_dag_run.run_id = "manual__2026-05-04T00:00:00+00:00"
    context = {"task_instance": mock_ti, "dag_run": mock_dag_run}
    import hashlib

    expected_hash = hashlib.sha256(operator.query.encode("utf-8")).hexdigest()
    expected_blob_name = (
        f"data/my_bundle/versions/v123/managed-temp/{expected_hash}.sql"
    )
    expected_gcs_uri = f"gs://my-example-bucket/{expected_blob_name}"
    with patch(
        "airflow.providers.google.cloud.operators.dataproc.DataprocCreateBatchOperator.execute"
    ) as mock_super_execute:
        operator.execute(context)
        mock_storage_client_cls.assert_called_once()
        mock_storage_client.bucket.assert_called_once_with("my-example-bucket")
        mock_bucket.blob.assert_called_once_with(expected_blob_name)
        mock_blob.upload_from_string.assert_called_once_with("SELECT 1;")
        assert (
            operator.batch["spark_sql_batch"]["query_file_uri"]
            == expected_gcs_uri
        )
        mock_super_execute.assert_called_once_with(context)


def test_create_dataproc_create_batch_operator_task_inline_sql():
    """Tests factory instantiates operator with basic fields."""
    import pendulum
    from airflow.models import DAG

    action = MagicMock()
    action.type = "sql"
    action.name = "my_sql_action"
    action.query = "SELECT 2;"
    action.filename = None
    action.deps_bucket = None
    action.region = "us-central1"
    action.execution_timeout = None
    action.impersonation_chain = None
    action.labels = {"label1": "value1"}
    action.trigger_rule = "all_success"
    action.config.resource_profile.runtime_config = {}
    action.config.resource_profile.environment_config = {}
    action.params = None
    pipeline = MagicMock()
    pipeline.defaults.cloudDefault.project = "my-pipeline-project"
    pipeline.metadata.pipelineId = "overridden_dag_id_in_api_py"
    dag = DAG(
        dag_id="test_dag",
        default_args={},
        start_date=pendulum.today("UTC").add(days=-1),
        schedule="@daily",
    )
    with patch.dict(os.environ, {"GCS_BUCKET": "env-bucket"}):
        operator = create_dataproc_create_batch_operator_task(
            action, pipeline, dag
        )
        DataprocCreateBatchInlineSqlOperator = (
            get_dataproc_create_batch_inline_sql_operator_class()
        )
        assert isinstance(operator, DataprocCreateBatchInlineSqlOperator)
        assert operator.task_id == "my_sql_action"
        assert operator.query == "SELECT 2;"
        assert operator.gcs_bucket == "env-bucket"


@patch("google.cloud.storage.Client")
def test_dataproc_submit_job_inline_sql_operator_execute(
    mock_storage_client_cls,
):
    """Tests operator uploads query to hashed path derived from dag_id."""
    import pendulum
    from airflow.models import DAG

    mock_storage_client = mock_storage_client_cls.return_value
    mock_bucket = MagicMock()
    mock_blob = MagicMock()
    mock_storage_client.bucket.return_value = mock_bucket
    mock_bucket.blob.return_value = mock_blob
    dag_notes = json.dumps(
        {
            "op_bundle": "my_bundle",
            "op_version": "v123",
            "op_pipeline": "my_pipeline",
        }
    )
    test_dag = DAG(
        dag_id="my_bundle__v__v123__my_pipeline",
        doc_md=dag_notes,
        start_date=pendulum.today("UTC").add(days=-1),
        schedule="@daily",
    )
    job_config = {"spark_sql_job": {}}
    DataprocSubmitJobInlineSqlOperator = (
        get_dataproc_submit_job_inline_sql_operator_class()
    )
    operator = DataprocSubmitJobInlineSqlOperator(
        task_id="test_action",
        query="SELECT 5;",
        gcs_bucket="my-example-bucket",
        region="us-central1",
        project_id="my-project",
        job=job_config,
        dag=test_dag,
    )
    mock_ti = MagicMock()
    mock_ti.try_number = 2
    mock_dag_run = MagicMock()
    mock_dag_run.run_id = "manual__2026-05-04T00:00:00+00:00"
    context = {"task_instance": mock_ti, "dag_run": mock_dag_run}
    import hashlib

    expected_hash = hashlib.sha256(operator.query.encode("utf-8")).hexdigest()
    expected_blob_name = (
        f"data/my_bundle/versions/v123/managed-temp/{expected_hash}.sql"
    )
    expected_gcs_uri = f"gs://my-example-bucket/{expected_blob_name}"
    with patch(
        "airflow.providers.google.cloud.operators.dataproc.DataprocSubmitJobOperator.execute"
    ) as mock_super_execute:
        operator.execute(context)
        mock_storage_client_cls.assert_called_once()
        mock_storage_client.bucket.assert_called_once_with("my-example-bucket")
        mock_bucket.blob.assert_called_once_with(expected_blob_name)
        mock_blob.upload_from_string.assert_called_once_with("SELECT 5;")
        assert (
            operator.job["spark_sql_job"]["query_file_uri"] == expected_gcs_uri
        )
        mock_super_execute.assert_called_once_with(context)


def test_create_bq_dts_task():
    """Tests creating BigQuery DTS TaskGroup."""
    import pendulum
    from airflow.models import DAG
    from airflow.utils.task_group import TaskGroup

    action = MagicMock()
    action.name = "my_dts_action"
    action.config.project_id = "dts-proj"
    action.config.location = "dts-loc"
    action.config.transfer_config_id = "config-789"
    action.config.runtime_params = None
    action.config.requested_run_time = "2026-06-23T00:00:00Z"
    action.config.requested_time_range = None
    action.config.impersonation_chain = [
        "dts-sa@dts-proj.iam.gserviceaccount.com"
    ]
    action.execution_timeout = "1000s"
    action.trigger_rule = "all_success"
    action.type = "sql"
    pipeline = MagicMock()
    pipeline.defaults.cloudDefault.project = "default-proj"
    pipeline.defaults.cloudDefault.region = "default-reg"
    dag = DAG(dag_id="test_dts_dag", start_date=pendulum.today("UTC"))
    task_group = create_bq_dts_task(action, pipeline, dag)
    assert isinstance(task_group, TaskGroup)
    assert task_group.group_id == "my_dts_action"
    children = task_group.children
    assert len(children) == 2
    assert "my_dts_action.my_dts_action_start" in children
    assert "my_dts_action.my_dts_action_sensor" in children
    start_task = children["my_dts_action.my_dts_action_start"]
    sensor_task = children["my_dts_action.my_dts_action_sensor"]
    assert start_task.transfer_config_id == "config-789"
    assert start_task.project_id == "dts-proj"
    assert start_task.location == "dts-loc"
    assert start_task.requested_run_time == {"seconds": 1782172800}
    assert start_task.impersonation_chain == [
        "dts-sa@dts-proj.iam.gserviceaccount.com"
    ]
    assert sensor_task.transfer_config_id == "config-789"
    assert sensor_task.project_id == "dts-proj"
    assert sensor_task.run_id == (
        "{{ task_instance.xcom_pull("
        "task_ids='my_dts_action.my_dts_action_start', key='run_id') }}"
    )


def test_create_bq_dts_task_with_time_range():
    """Tests creating BigQuery DTS TaskGroup with requested_time_range."""
    import pendulum
    from airflow.models import DAG
    from airflow.utils.task_group import TaskGroup

    action = MagicMock()
    action.name = "my_dts_action_range"
    action.config.project_id = "dts-proj"
    action.config.location = "dts-loc"
    action.config.transfer_config_id = "config-789"
    action.config.runtime_params = None
    action.config.requested_run_time = None
    action.config.requested_time_range = {
        "start_time": "2026-06-20T00:00:00Z",
        "end_time": "2026-06-21T00:00:00Z",
    }
    action.config.impersonation_chain = [
        "dts-sa@dts-proj.iam.gserviceaccount.com"
    ]
    action.execution_timeout = "1000s"
    action.trigger_rule = "all_success"
    action.type = "pyspark"
    pipeline = MagicMock()
    pipeline.defaults.cloudDefault.project = "default-proj"
    pipeline.defaults.cloudDefault.region = "default-reg"
    dag = DAG(dag_id="test_dts_dag_range", start_date=pendulum.today("UTC"))
    task_group = create_bq_dts_task(action, pipeline, dag)
    assert isinstance(task_group, TaskGroup)
    assert task_group.group_id == "my_dts_action_range"
    children = task_group.children
    assert len(children) == 2
    assert "my_dts_action_range.my_dts_action_range_start" in children
    assert "my_dts_action_range.my_dts_action_range_sensor" in children
    start_task = children["my_dts_action_range.my_dts_action_range_start"]
    sensor_task = children["my_dts_action_range.my_dts_action_range_sensor"]
    assert start_task.transfer_config_id == "config-789"
    assert start_task.project_id == "dts-proj"
    assert start_task.location == "dts-loc"
    assert start_task.requested_run_time is None
    assert start_task.requested_time_range == {
        "start_time": {"seconds": 1781913600},
        "end_time": {"seconds": 1782000000},
    }
    assert start_task.impersonation_chain == [
        "dts-sa@dts-proj.iam.gserviceaccount.com"
    ]
    assert sensor_task.transfer_config_id == "config-789"
    assert sensor_task.project_id == "dts-proj"
    assert sensor_task.run_id == (
        "{{ task_instance.xcom_pull("
        "task_ids='my_dts_action_range.my_dts_action_range_start', "
        "key='run_id') }}"
    )


def test_create_bq_dts_task_defaults():
    """Tests creating BigQuery DTS TaskGroup defaults requested_run_time."""
    import pendulum
    from airflow.models import DAG

    action = MagicMock()
    action.name = "my_dts_action_defaults"
    action.config.project_id = None
    action.config.location = None
    action.config.transfer_config_id = "config-123"
    action.config.runtime_params = None
    action.config.requested_run_time = None
    action.config.requested_time_range = None
    action.config.impersonation_chain = None
    action.execution_timeout = None
    action.trigger_rule = "all_success"
    action.type = "notebook"
    pipeline = MagicMock()
    pipeline.defaults.cloudDefault.project = "default-proj"
    pipeline.defaults.cloudDefault.region = "default-reg"
    dag = DAG(dag_id="test_dts_dag_defaults", start_date=pendulum.today("UTC"))
    task_group = create_bq_dts_task(action, pipeline, dag)
    start_task = task_group.children[
        "my_dts_action_defaults.my_dts_action_defaults_start"
    ]
    assert start_task.requested_run_time == {
        "seconds": (
            "{{ logical_date.timestamp() | int if logical_date is defined "
            "else execution_date.timestamp() | int }}"
        )
    }
    assert start_task.requested_time_range is None


def test_create_local_dataform_task_with_labels_and_params():
    """Tests creating local Dataform task with labels and params."""
    import pendulum
    from airflow.models import DAG
    from airflow.providers.cncf.kubernetes.operators.pod import (
        KubernetesPodOperator,
    )

    from orchestration_pipelines_lib.utils import dataform_validator

    action = MagicMock(
        name="my_dataform_action",
        labels={"env": "prod", "team": "data"},
        params={"run_date": "2024-01-01", "id": "123"},
        execution_timeout="600s",
        trigger_rule="all_success",
    )
    action.name = "my_dataform_action"
    dag = DAG(dag_id="test_dataform_dag", start_date=pendulum.today("UTC"))
    task = create_local_dataform_task(
        action, MagicMock(), "gs://example-bucket/workspace/", dag
    )
    assert isinstance(task, KubernetesPodOperator)
    assert task.task_id == "my_dataform_action"
    assert task.labels == {"env": "prod", "team": "data"}
    assert task.cmds == ["/bin/sh", "-c"]
    assert task.arguments == [
        dataform_validator.LOCAL_DATAFORM_SHELL_SCRIPT,
        dataform_validator.LOCAL_DATAFORM_SHELL_ARG0,
        "--job-label=env=prod",
        "--job-label=team=data",
        "--var=run_date=2024-01-01",
        "--var=id=123",
    ]
    assert task.env_vars[0].name == "GCS_BUCKET_PATH"
    assert task.env_vars[0].value == "gs://example-bucket/workspace"


def test_create_local_dataform_task_without_labels_and_params():
    """Tests creating local Dataform task without labels and params."""
    import pendulum
    from airflow.models import DAG
    from airflow.providers.cncf.kubernetes.operators.pod import (
        KubernetesPodOperator,
    )

    from orchestration_pipelines_lib.utils import dataform_validator

    action = MagicMock(
        labels=None,
        params=None,
        execution_timeout=None,
        trigger_rule="all_success",
    )
    action.name = "my_dataform_action"
    dag = DAG(dag_id="test_dataform_dag", start_date=pendulum.today("UTC"))
    task = create_local_dataform_task(
        action, MagicMock(), "gs://example-bucket/workspace", dag
    )
    assert isinstance(task, KubernetesPodOperator)
    assert task.task_id == "my_dataform_action"
    assert task.labels == {}
    assert task.arguments == [
        dataform_validator.LOCAL_DATAFORM_SHELL_SCRIPT,
        dataform_validator.LOCAL_DATAFORM_SHELL_ARG0,
    ]


def test_create_local_dataform_task_validates_gcs_path():
    """Tests parse-time GCS_BUCKET_PATH validation and Jinja deferral."""
    import pendulum
    from airflow.models import DAG

    action = MagicMock(
        type="dataform_pipeline",
        labels={},
        params={},
        execution_timeout=None,
        trigger_rule="all_success",
    )
    action.name = "my_dataform_action"
    dag = DAG(dag_id="test_dataform_dag", start_date=pendulum.today("UTC"))

    for bad_path in (
        "",
        None,
        "/local/path",
        "gs://UPPER/p",
        "gs://bkt/a; id",
        "gs://bkt/a/*",
        "gs://bkt/a/../b",
    ):
        with pytest.raises(
            RuntimeError, match="Invalid local Dataform GCS_BUCKET_PATH"
        ):
            create_local_dataform_task(action, MagicMock(), bad_path, dag)

    jinja_path = "gs://example-bucket/{{ dag_run.conf.workspace }}"
    task = create_local_dataform_task(action, MagicMock(), jinja_path, dag)
    assert task.env_vars[0].value == jinja_path
    with pytest.raises(
        ValueError, match="Invalid local Dataform GCS_BUCKET_PATH"
    ):
        task.pre_execute({})


def test_create_ai_task_vertex_upload_model():
    """Tests creating Vertex AI UploadModelOperator from AIAction."""
    import pendulum
    from airflow.models import DAG
    from airflow.providers.google.cloud.operators.vertex_ai import (
        model_service,
    )

    UploadModelOperator = model_service.UploadModelOperator

    action = MagicMock()
    action.name = "upload_model_vertex"
    action.provider = "agent_platform"
    action.ai_action_type = "model_upload"
    action.execution_timeout = "600s"
    action.trigger_rule = "all_success"
    action.config.model_name = "Predictor"
    action.config.description = "Model"
    action.config.model_artifact_uri = "gs://my-bucket/models/spark_rf_model"
    action.config.serving_container_image_uri = (
        "us-docker.pkg.dev/vertex-ai/prediction/sklearn-cpu.1-4:latest"
    )
    action.config.project_id = "custom-project"
    action.config.location = "us-central1"
    action.config.impersonation_chain = [
        "sa@custom-project.iam.gserviceaccount.com"
    ]
    action.labels = {"model_type": "rf", "env": "prod"}
    pipeline = MagicMock()
    pipeline.defaults.cloudDefault.project = "default-project"
    pipeline.defaults.cloudDefault.region = "default-region"
    dag = DAG(dag_id="test_ai_dag", start_date=pendulum.today("UTC"))
    task = create_ai_task(action, pipeline, dag)
    assert isinstance(task, UploadModelOperator)
    assert task.task_id == "upload_model_vertex"
    assert task.project_id == "custom-project"
    assert task.region == "us-central1"
    assert task.impersonation_chain == [
        "sa@custom-project.iam.gserviceaccount.com"
    ]
    assert task.model == {
        "display_name": "Predictor",
        "artifact_uri": "gs://my-bucket/models/spark_rf_model",
        "container_spec": {
            "image_uri": (
                "us-docker.pkg.dev/vertex-ai/prediction/sklearn-cpu.1-4:latest"
            )
        },
        "description": "Model",
        "labels": {"model_type": "rf", "env": "prod"},
    }
    assert task.trigger_rule == "all_success"


def test_create_ai_task_vertex_batch_inference():
    """Tests creating CreateBatchPredictionJobOperator from AIAction."""
    import pendulum
    from airflow.models import DAG
    from airflow.providers.google.cloud.operators.vertex_ai import (  # noqa: E501
        batch_prediction_job,
    )

    CreateBatchPredictionJobOperator = (
        batch_prediction_job.CreateBatchPredictionJobOperator
    )

    action = MagicMock()
    action.name = "run_vertex_batch_prediction"
    action.provider = "agent_platform"
    action.ai_action_type = "batch_inference"
    action.execution_timeout = "1200s"
    action.trigger_rule = "all_success"
    action.config.job_display_name = "days_batch_pred"
    action.config.model_name = "projects/123/locations/us-central1/models/456"
    action.config.instances_format = "bigquery"
    action.config.predictions_format = "bigquery"
    action.config.bigquery_source = "bq://my-proj.mlops.test_data"
    action.config.gcs_source = None
    action.config.bigquery_destination_prefix = "bq://my-proj.mlops"
    action.config.gcs_destination_prefix = None
    action.config.project_id = "custom-project"
    action.config.location = "us-central1"
    action.config.impersonation_chain = [
        "sa@custom-project.iam.gserviceaccount.com"
    ]
    action.labels = {"env": "staging"}
    pipeline = MagicMock()
    pipeline.defaults.cloudDefault.project = "default-project"
    pipeline.defaults.cloudDefault.region = "default-region"
    dag = DAG(dag_id="test_batch_pred_dag", start_date=pendulum.today("UTC"))
    task = create_ai_task(action, pipeline, dag)
    assert isinstance(task, CreateBatchPredictionJobOperator)
    assert task.task_id == "run_vertex_batch_prediction"
    assert task.project_id == "custom-project"
    assert task.region == "us-central1"
    assert task.job_display_name == "days_batch_pred"
    assert task.model_name == "projects/123/locations/us-central1/models/456"
    assert task.instances_format == "bigquery"
    assert task.predictions_format == "bigquery"
    assert task.bigquery_source == "bq://my-proj.mlops.test_data"
    assert task.bigquery_destination_prefix == "bq://my-proj.mlops"
    assert task.machine_type == "n1-standard-4"
    assert task.impersonation_chain == [
        "sa@custom-project.iam.gserviceaccount.com"
    ]
    assert task.labels == {"env": "staging"}


def test_create_ai_task_unsupported_provider():
    """Tests that unsupported AI provider raises ValueError."""
    action = MagicMock()
    action.provider = "unsupported_provider"
    pipeline = MagicMock()
    dag = MagicMock()
    with pytest.raises(ValueError, match="Unsupported AI provider"):
        create_ai_task(action, pipeline, dag)


def test_create_ai_task_unsupported_action_type():
    """Tests that unsupported agent_platform action type raises ValueError."""
    action = MagicMock()
    action.provider = "agent_platform"
    action.ai_action_type = "unsupported_type"
    pipeline = MagicMock()
    dag = MagicMock()
    with pytest.raises(
        ValueError, match="Unsupported agent_platform action type"
    ):
        create_ai_task(action, pipeline, dag)


@patch(
    "orchestration_pipelines_lib.dag_generator.airflow_adapters.common_utils.task_utils.gcs_utils.upload_run_notebook_if_needed"
)
@patch(
    "orchestration_pipelines_lib.dag_generator.airflow_adapters.common_utils.task_utils.gcs_utils.get_run_notebook_gcs_path",
    return_value="gs://fake/notebook_runner.py",
)
def test_dataproc_ephemeral_task_setup_and_teardown(mock_get_path, mock_upload):
    """Tests dataproc_ephemeral_task configures setup and teardown."""
    import pendulum
    from airflow.models import DAG
    from airflow.providers.google.cloud.operators.dataproc import (
        DataprocCreateClusterOperator,
        DataprocDeleteClusterOperator,
        DataprocSubmitJobOperator,
    )
    from airflow.utils.task_group import TaskGroup

    action = MagicMock()
    action.name = "ephemeral_action"
    action.type = "pyspark"
    action.config.cluster_config = {"master_config": {}}
    action.config.project_id = "test-project"
    action.config.region = "us-central1"
    action.config.cluster_name = "test-cluster"
    action.config.properties = {}
    action.deps_bucket = None
    action.py_files = None
    action.impersonation_chain = None
    action.trigger_rule = "all_success"
    action.labels = {"key": "val"}
    action.execution_timeout = None
    dag = DAG(
        dag_id="test_dag_ephemeral",
        start_date=pendulum.today("UTC").add(days=-1),
        schedule="@daily",
    )
    tg = dataproc_ephemeral_task(action, dag)
    assert isinstance(tg, TaskGroup)
    create_task = dag.get_task(f"{action.name}.{action.name}_create_cluster")
    submit_task = dag.get_task(f"{action.name}.{action.name}_submit_job")
    delete_task = dag.get_task(f"{action.name}.{action.name}_delete_cluster")
    assert isinstance(create_task, DataprocCreateClusterOperator)
    assert isinstance(submit_task, DataprocSubmitJobOperator)
    assert isinstance(delete_task, DataprocDeleteClusterOperator)
    assert isinstance(create_task, RuntimeResolutionMixin)
    assert isinstance(delete_task, RuntimeResolutionMixin)
    assert create_task.is_setup
    assert delete_task.is_teardown
    mock_get_path.assert_not_called()
    mock_upload.assert_not_called()


MODULE_PATH = "orchestration_pipelines_lib.dag_generator.airflow_adapters.common_utils.task_utils"  # noqa: E501


@pytest.fixture
def mock_utils():
    """Mocks common_utils.utils in task_utils."""
    with patch(f"{MODULE_PATH}.utils", autospec=True) as mock:
        yield mock


@pytest.mark.parametrize(
    ("extra_data", "expected_match"),
    [
        (None, "Failed to create task for action 'my_action': boom"),
        (
            "my_module.my_func",
            "Failed to create task for action 'my_action' from 'my_module.my_func': boom",
        ),
    ],
)
def test_wrap_task_creation_error_wraps_exception(extra_data, expected_match):
    """Tests wrap_task_creation_error wraps exceptions in RuntimeError."""
    with pytest.raises(
        RuntimeError,
        match=expected_match,
    ) as exc_info:
        with wrap_task_creation_error("my_action", extra_data):
            raise ValueError("boom")

    assert isinstance(exc_info.value.__cause__, ValueError)


@pytest.fixture
def sample_dag():
    """Returns a real Airflow DAG instance for operator tests."""
    import pendulum
    from airflow.models import DAG

    return DAG(
        dag_id="test_dag",
        start_date=pendulum.today("UTC"),
        schedule="@daily",
    )


@pytest.fixture
def pipeline() -> PipelineModel:
    """Returns a PipelineModel with cloudDefault defaults configured."""
    return PipelineModel(
        defaults=DefaultsModel(
            cloudDefault=CloudDefaultsModel(
                project="default-gcp-project",
                region="europe-west1",
            )
        ),
        metadata=MetaDataModel(
            pipelineId="test-pipeline",
            description="Test pipeline",
            owner="test-owner",
        ),
        runner=RunnerType.AIRFLOW,
        triggers=[],
        actions=[],
    )


@pytest.fixture
def python_script_action_full() -> PythonScriptActionModel:
    """Returns a PythonScriptActionModel with all fields populated."""
    return PythonScriptActionModel(
        name="my_python_task",
        type="script",
        filename="my_script.py",
        depends_on=None,
        execution_timeout="10m",
        trigger_rule="all_success",
        config=PythonScriptConfigurationModel(
            python_callable="my_module.my_function",
            op_kwargs={"param1": "value1", "param2": "value2"},
        ),
    )


@pytest.fixture
def python_script_action_minimal(
    python_script_action_full: PythonScriptActionModel,
) -> PythonScriptActionModel:
    """Returns a PythonScriptActionModel with minimal fields."""
    return replace(
        python_script_action_full,
        name="my_minimal_task",
        filename="minimal_script.py",
        execution_timeout=None,
        config=PythonScriptConfigurationModel(
            python_callable="minimal.func",
            op_kwargs=None,
        ),
    )


def test_creates_operator_with_full_params(
    python_script_action_full,
    pipeline,
    sample_dag,
):
    """Tests creating Python script task with all parameters provided."""
    result = create_python_script_task(
        get_operator=adapter_imports.get_python_operator,
        action=python_script_action_full,
        pipeline=pipeline,
        dag=sample_dag,
    )

    assert isinstance(result, adapter_imports.get_python_operator())
    assert result.task_id == "my_python_task"
    assert callable(result.python_callable)
    assert result.op_kwargs == {"param1": "value1", "param2": "value2"}
    assert result.execution_timeout == timedelta(minutes=10)
    assert result.trigger_rule == "all_success"
    assert result.doc_md == json.dumps({"op_action_name": "my_python_task"})
    assert result.dag == sample_dag


def test_creates_operator_with_minimal_params(
    python_script_action_minimal,
    pipeline,
    sample_dag,
):
    """Tests creating Python script task with minimal configuration."""
    result = create_python_script_task(
        get_operator=adapter_imports.get_python_operator,
        action=python_script_action_minimal,
        pipeline=pipeline,
        dag=sample_dag,
    )

    assert isinstance(result, adapter_imports.get_python_operator())
    assert result.op_kwargs == {}
    assert result.execution_timeout is None
    assert result.trigger_rule == "all_success"


def test_get_action_retry_kwargs_none():
    """Tests get_action_retry_kwargs when action has no retry_policy."""
    action = MagicMock(retry_policy=None)

    result = get_action_retry_kwargs(action)

    assert result == {}


def test_get_action_retry_kwargs_max_retries_only():
    """Tests get_action_retry_kwargs with max_retries only."""
    action = MagicMock()
    action.retry_policy.max_retries = 3
    action.retry_policy.fixed_delay = None

    result = get_action_retry_kwargs(action)

    expected = {
        "retries": 3,
        "_op_custom_retry_policy": action.retry_policy,
    }
    if AIRFLOW_3_RETRY_SUPPORTED:
        expected["retry_policy"] = None

    assert result == expected


def test_get_action_retry_kwargs_with_fixed_delay():
    """Tests get_action_retry_kwargs with max_retries and fixed_delay."""
    action = MagicMock()
    action.retry_policy.max_retries = 2
    action.retry_policy.fixed_delay.retry_delay = "30s"

    result = get_action_retry_kwargs(action)

    expected = {
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "_op_custom_retry_policy": action.retry_policy,
    }
    if AIRFLOW_3_RETRY_SUPPORTED:
        expected["retry_policy"] = None

    assert result == expected


def test_create_bq_operation_task_with_retry_policy():
    """Tests that create_bq_operation_task sets retries and retry_delay."""
    import pendulum
    from airflow.models import DAG

    action = MagicMock()
    action.name = "test_bq_retry"
    action.query = "SELECT 1"
    action.filename = None
    action.params = None
    action.labels = None
    action.config.destination_table = None
    action.config.location = "US"
    action.execution_timeout = None
    action.impersonation_chain = None
    action.trigger_rule = "all_success"
    action.type = "sql"
    action.retry_policy.max_retries = 4
    action.retry_policy.fixed_delay.retry_delay = "1m"
    pipeline = MagicMock()
    pipeline.defaults.cloudDefault.project = "test-project"
    dag = DAG(dag_id="test_dag_bq_retry", start_date=pendulum.today("UTC"))

    task = create_bq_operation_task(action, pipeline, dag=dag)

    assert task.retries == 4
    assert task.retry_delay == timedelta(minutes=1)
    assert task._op_custom_retry_policy == action.retry_policy


def test_runtime_wrapper_imports_and_filters_kwargs(
    python_script_action_full,
    pipeline,
    sample_dag,
    mock_utils,
):
    """Tests runtime wrapper imports callable and filters kwargs."""
    task = create_python_script_task(
        get_operator=adapter_imports.get_python_operator,
        action=python_script_action_full,
        pipeline=pipeline,
        dag=sample_dag,
    )
    mock_imported_callable = Mock()
    mock_utils.import_callable.return_value = mock_imported_callable

    wrapper_result = task.python_callable(
        param1="passed_val_1",
        param2="passed_val_2",
        airflow_context_var="should_be_ignored",
    )

    mock_utils.import_callable.assert_called_once_with(
        "my_script.py", "my_module.my_function"
    )
    mock_imported_callable.assert_called_once_with(
        param1="passed_val_1", param2="passed_val_2"
    )
    assert wrapper_result == mock_imported_callable.return_value


@pytest.fixture
def venv_action_req_path() -> PythonVirtualenvActionModel:
    """Returns a virtualenv action configured with requirements_path."""
    return PythonVirtualenvActionModel(
        name="my_venv_task_path",
        type="python-virtual-env",
        filename="my_script.py",
        depends_on=None,
        execution_timeout="15m",
        trigger_rule="all_done",
        config=PythonVirtualenvConfigurationModel(
            python_callable="my_module.my_func",
            op_kwargs={"param": "value"},
            requirements_path="/path/to/requirements.txt",
            requirements=["pandas", "numpy"],
            system_site_packages=True,
        ),
    )


@pytest.fixture
def venv_action_req_list(
    venv_action_req_path: PythonVirtualenvActionModel,
) -> PythonVirtualenvActionModel:
    """Returns a virtualenv action configured with requirements list."""
    return replace(
        venv_action_req_path,
        name="my_venv_task_list",
        execution_timeout="10m",
        trigger_rule="all_success",
        config=replace(
            venv_action_req_path.config,
            requirements_path=None,
            requirements=["pandas==2.0.0", "requests"],
            system_site_packages=False,
        ),
    )


@pytest.fixture
def venv_action_minimal(
    venv_action_req_path: PythonVirtualenvActionModel,
) -> PythonVirtualenvActionModel:
    """Returns a virtualenv action with minimal configuration."""
    return replace(
        venv_action_req_path,
        name="my_venv_task_min",
        execution_timeout=None,
        trigger_rule="all_success",
        config=PythonVirtualenvConfigurationModel(
            python_callable="my_module.my_func",
        ),
    )


def _dummy_venv_callable():
    """Dummy callable for PythonVirtualenvOperator tests."""


def test_creates_venv_task_prefers_requirements_path(
    venv_action_req_path,
    pipeline,
    sample_dag,
    mock_utils,
):
    """Tests creating virtualenv task prefers requirements_path."""
    mock_utils.import_callable.return_value = _dummy_venv_callable

    result = create_python_virtualenv_task(
        get_operator=adapter_imports.get_python_virtualenv_operator,
        action=venv_action_req_path,
        pipeline=pipeline,
        dag=sample_dag,
    )

    assert isinstance(result, adapter_imports.get_python_virtualenv_operator())
    mock_utils.import_callable.assert_called_once_with(
        "my_script.py", "my_module.my_func"
    )
    assert result.task_id == "my_venv_task_path"
    assert result.python_callable is _dummy_venv_callable
    assert result.op_kwargs == {"param": "value"}
    assert result.requirements == ["/path/to/requirements.txt"]
    assert result.system_site_packages is True
    assert result.execution_timeout == timedelta(minutes=15)
    assert result.trigger_rule == "all_done"
    assert result.doc_md == json.dumps({"op_action_name": "my_venv_task_path"})
    assert result.dag == sample_dag


def test_creates_venv_task_uses_requirements_list(
    venv_action_req_list,
    pipeline,
    sample_dag,
    mock_utils,
):
    """Tests creating virtualenv task when requirements_path is None."""
    mock_utils.import_callable.return_value = _dummy_venv_callable

    result = create_python_virtualenv_task(
        get_operator=adapter_imports.get_python_virtualenv_operator,
        action=venv_action_req_list,
        pipeline=pipeline,
        dag=sample_dag,
    )

    assert result.requirements == ["pandas==2.0.0", "requests"]
    assert result.system_site_packages is False


def test_creates_venv_task_with_minimal_params(
    venv_action_minimal,
    pipeline,
    sample_dag,
    mock_utils,
):
    """Tests creating virtualenv task with minimal configuration."""
    mock_utils.import_callable.return_value = _dummy_venv_callable

    result = create_python_virtualenv_task(
        get_operator=adapter_imports.get_python_virtualenv_operator,
        action=venv_action_minimal,
        pipeline=pipeline,
        dag=sample_dag,
    )

    assert result.op_kwargs == {}
    assert result.requirements == []
    assert result.system_site_packages is False
    assert result.execution_timeout is None
    assert result.trigger_rule == "all_success"


def test_venv_raises_runtime_error_if_not_callable(
    venv_action_req_list,
    pipeline,
    sample_dag,
    mock_utils,
):
    """Tests RuntimeError raised when target does not resolve to a callable."""
    mock_utils.import_callable.return_value = "This is a string, not a function"

    with pytest.raises(RuntimeError) as exc_info:
        create_python_virtualenv_task(
            get_operator=adapter_imports.get_python_virtualenv_operator,
            action=venv_action_req_list,
            pipeline=pipeline,
            dag=sample_dag,
        )

    assert str(exc_info.value) == (
        "Failed to create task for action 'my_venv_task_list' "
        "from 'my_module.my_func': Action my_venv_task_list: "
        "filename my_script.py with callable my_module.my_func "
        "did not resolve to a callable object."
    )
    assert isinstance(exc_info.value.__cause__, ValueError)


@pytest.fixture
def dbt_action_full() -> DBTActionModel:
    """Returns a DBTActionModel with all optional parameters set."""
    return DBTActionModel(
        name="dbt_full_run",
        type="dbt_pipeline",
        engine="dbt",
        execution_mode="local",
        depends_on=None,
        source=DbtLocalExecutionModel(path="/opt/dbt/my_project"),
        params={"vars": '{"date": "2023-01-01"}'},
        execution_timeout="30m",
        trigger_rule="all_success",
    )


@pytest.fixture
def dbt_action_minimal(dbt_action_full: DBTActionModel) -> DBTActionModel:
    """Returns a DBTActionModel with minimal configuration."""
    return replace(
        dbt_action_full,
        name="dbt_minimal_run",
        source=DbtLocalExecutionModel(path="/opt/dbt/minimal_project"),
        params={},
        execution_timeout=None,
    )


def test_creates_dbt_task_with_full_params(
    dbt_action_full,
    pipeline,
    sample_dag,
):
    """Tests creating DBT task with all parameters configured."""
    result = create_dbt_task(
        get_operator=adapter_imports.get_python_operator,
        action=dbt_action_full,
        pipeline=pipeline,
        dag=sample_dag,
    )

    assert isinstance(result, adapter_imports.get_python_operator())
    assert result.task_id == "dbt_full_run"
    assert result.python_callable is invoke_dbt
    assert result.execution_timeout == timedelta(minutes=30)
    assert result.trigger_rule == "all_success"
    assert result.doc_md == json.dumps({"op_action_name": "dbt_full_run"})
    assert result.dag == sample_dag
    expected_op_kwargs = {
        "project_dir": "/opt/dbt/my_project",
        "profiles_dir": "/opt/dbt/my_project",
        "params": {"vars": '{"date": "2023-01-01"}'},
    }
    assert result.op_kwargs == expected_op_kwargs


def test_creates_dbt_task_with_minimal_params(
    dbt_action_minimal,
    pipeline,
    sample_dag,
):
    """Tests creating DBT task with minimal parameters."""
    result = create_dbt_task(
        get_operator=adapter_imports.get_python_operator,
        action=dbt_action_minimal,
        pipeline=pipeline,
        dag=sample_dag,
    )

    assert result.execution_timeout is None
    assert result.trigger_rule == "all_success"
    expected_op_kwargs = {
        "project_dir": "/opt/dbt/minimal_project",
        "profiles_dir": "/opt/dbt/minimal_project",
    }
    assert result.op_kwargs == expected_op_kwargs


def test_creates_dbt_task_with_invocations(
    dbt_action_full,
    pipeline,
    sample_dag,
):
    """Tests creating DBT task with structured invocations."""
    from orchestration_pipelines_lib.internal_models.actions import (
        DbtInvocationModel,
    )

    action_with_invocations = replace(
        dbt_action_full,
        invocations=[
            DbtInvocationModel(command="deps"),
            DbtInvocationModel(
                command="run-operation",
                macro="grant_select",
                args={"role": "reporter", "dry_run": False},
            ),
            DbtInvocationModel(
                command="build",
                select=["model_1"],
                full_refresh=True,
            ),
        ],
    )

    result = create_dbt_task(
        get_operator=adapter_imports.get_python_operator,
        action=action_with_invocations,
        pipeline=pipeline,
        dag=sample_dag,
    )

    assert result.op_kwargs["project_dir"] == "/opt/dbt/my_project"
    assert result.op_kwargs["profiles_dir"] == "/opt/dbt/my_project"
    assert result.op_kwargs["invocations"] == [
        {
            "command": "deps",
            "select": None,
            "exclude": None,
            "vars": None,
            "full_refresh": False,
            "fail_fast": False,
            "threads": None,
            "target": None,
            "extra_args": None,
            "macro": None,
            "args": None,
        },
        {
            "command": "run-operation",
            "select": None,
            "exclude": None,
            "vars": None,
            "full_refresh": False,
            "fail_fast": False,
            "threads": None,
            "target": None,
            "extra_args": None,
            "macro": "grant_select",
            "args": {"role": "reporter", "dry_run": False},
        },
        {
            "command": "build",
            "select": ["model_1"],
            "exclude": None,
            "vars": None,
            "full_refresh": True,
            "fail_fast": False,
            "threads": None,
            "target": None,
            "extra_args": None,
            "macro": None,
            "args": None,
        },
    ]


@patch.dict("os.environ", {"GCS_BUCKET": "composer-bucket"})
def test_creates_dbt_task_with_default_gcs_bucket_output_uri(
    dbt_action_minimal,
    pipeline,
    sample_dag,
):
    """Tests that create_dbt_task populates standardized output_gcs_uri when GCS_BUCKET is set."""
    sample_dag.doc_md = json.dumps(
        {
            "op_bundle": "bundle_1",
            "op_version": "v123",
            "op_pipeline": "pipe_1",
        }
    )

    result = create_dbt_task(
        get_operator=adapter_imports.get_python_operator,
        action=dbt_action_minimal,
        pipeline=pipeline,
        dag=sample_dag,
    )

    assert result.op_kwargs["output_gcs_uri"] == (
        "gs://composer-bucket/orchestration_pipelines_outputs/"
        "bundle_1/versions/v123/pipe_1/{{ run_id }}/dbt_minimal_run/"
    )


def test_creates_dbt_task_with_custom_output_gcs_uri(
    dbt_action_minimal,
    pipeline,
    sample_dag,
):
    """Tests that create_dbt_task formats custom output_gcs_uri with pipeline metadata."""
    sample_dag.doc_md = json.dumps(
        {
            "op_bundle": "bundle_1",
            "op_version": "v123",
            "op_pipeline": "pipe_1",
        }
    )
    action_with_custom_uri = replace(
        dbt_action_minimal,
        output_gcs_uri="gs://custom-bucket/dbt-outputs/",
    )

    result = create_dbt_task(
        get_operator=adapter_imports.get_python_operator,
        action=action_with_custom_uri,
        pipeline=pipeline,
        dag=sample_dag,
    )

    assert result.op_kwargs["output_gcs_uri"] == (
        "gs://custom-bucket/dbt-outputs/"
        "bundle_1/versions/v123/pipe_1/{{ run_id }}/dbt_minimal_run/"
    )
    assert "knowledge_catalog" not in result.op_kwargs


def test_creates_dbt_task_with_knowledge_catalog_default_storage_uri(
    dbt_action_minimal,
    pipeline,
    sample_dag,
    monkeypatch,
):
    """Tests knowledge_catalog defaults storage_uri, project_id, and location."""
    monkeypatch.setenv("GCS_BUCKET", "composer-bucket")
    sample_dag.doc_md = json.dumps(
        {
            "op_bundle": "bundle_1",
            "op_version": "v123",
            "op_pipeline": "pipe_1",
        }
    )
    action = replace(
        dbt_action_minimal,
        knowledge_catalog=DbtKnowledgeCatalogModel(entry_group="my-dbt-group"),
    )

    result = create_dbt_task(
        get_operator=adapter_imports.get_python_operator,
        action=action,
        pipeline=pipeline,
        dag=sample_dag,
    )

    assert result.op_kwargs["knowledge_catalog"] == {
        "project_id": pipeline.defaults.cloudDefault.project,
        "location": pipeline.defaults.cloudDefault.region,
        "entry_group": "my-dbt-group",
        "storage_uri": (
            "gs://composer-bucket/orchestration_pipelines_outputs/"
            "bundle_1/versions/v123/pipe_1/{{ run_id }}/dbt_minimal_run/"
            "dataplex_metadata/"
        ),
        "aspects_only": False,
        "skip_bigquery_link": False,
        "include_entry_links": True,
        "async_mode": True,
    }


def test_creates_dbt_task_with_knowledge_catalog_custom_options(
    dbt_action_minimal,
    pipeline,
    sample_dag,
    monkeypatch,
):
    """Tests knowledge_catalog normalizes custom storage_uri and passes all flags."""
    monkeypatch.delenv("GCS_BUCKET", raising=False)
    action = replace(
        dbt_action_minimal,
        knowledge_catalog=DbtKnowledgeCatalogModel(
            entry_group="my-dbt-group",
            project_id="catalog-proj",
            location="europe-west1",
            storage_uri="gs://catalog-bucket/dbt-imports",
            aspects_only=True,
            skip_bigquery_link=True,
            include_entry_links=False,
            async_mode=False,
        ),
    )

    result = create_dbt_task(
        get_operator=adapter_imports.get_python_operator,
        action=action,
        pipeline=pipeline,
        dag=sample_dag,
    )

    assert result.op_kwargs["knowledge_catalog"] == {
        "project_id": "catalog-proj",
        "location": "europe-west1",
        "entry_group": "my-dbt-group",
        "storage_uri": "gs://catalog-bucket/dbt-imports/",
        "aspects_only": True,
        "skip_bigquery_link": True,
        "include_entry_links": False,
        "async_mode": False,
    }


@pytest.mark.parametrize(
    "bad_uri",
    ["http://bucket/path", "gs://", "gs:///", "gs://   /path"],
)
def test_creates_dbt_task_with_invalid_knowledge_catalog_storage_uri_fails(
    dbt_action_minimal,
    pipeline,
    sample_dag,
    bad_uri,
):
    """Tests create_dbt_task rejects malformed knowledge_catalog storage_uri."""
    action = replace(
        dbt_action_minimal,
        knowledge_catalog=DbtKnowledgeCatalogModel(
            entry_group="my-dbt-group", storage_uri=bad_uri
        ),
    )

    with pytest.raises(
        RuntimeError, match="Invalid Knowledge Catalog storage_uri"
    ):
        create_dbt_task(
            get_operator=adapter_imports.get_python_operator,
            action=action,
            pipeline=pipeline,
            dag=sample_dag,
        )


def test_creates_dbt_task_with_invalid_output_gcs_uri_fallback_fails(
    dbt_action_minimal,
    pipeline,
    sample_dag,
    monkeypatch,
):
    """Tests create_dbt_task validates storage_uri derived from output_gcs_uri."""
    monkeypatch.delenv("GCS_BUCKET", raising=False)
    action = replace(
        dbt_action_minimal,
        output_gcs_uri="gs:///bad-prefix",
        knowledge_catalog=DbtKnowledgeCatalogModel(entry_group="my-dbt-group"),
    )

    with pytest.raises(
        RuntimeError, match="Invalid Knowledge Catalog storage_uri"
    ):
        create_dbt_task(
            get_operator=adapter_imports.get_python_operator,
            action=action,
            pipeline=pipeline,
            dag=sample_dag,
        )


def test_creates_dbt_task_with_knowledge_catalog_missing_storage_uri_fails(
    dbt_action_minimal,
    pipeline,
    sample_dag,
    monkeypatch,
):
    """Tests create_dbt_task fails when no storage_uri, output_gcs_uri, or GCS_BUCKET exists."""
    monkeypatch.delenv("GCS_BUCKET", raising=False)
    action = replace(
        dbt_action_minimal,
        output_gcs_uri=None,
        knowledge_catalog=DbtKnowledgeCatalogModel(entry_group="my-dbt-group"),
    )

    with pytest.raises(
        RuntimeError,
        match="Knowledge Catalog ingestion requires 'storage_uri'",
    ):
        create_dbt_task(
            get_operator=adapter_imports.get_python_operator,
            action=action,
            pipeline=pipeline,
            dag=sample_dag,
        )


def test_creates_dbt_task_with_knowledge_catalog_missing_entry_group_fails(
    dbt_action_minimal,
    pipeline,
    sample_dag,
):
    """Tests create_dbt_task fails when entry_group is empty."""
    action_no_group = replace(
        dbt_action_minimal,
        knowledge_catalog=DbtKnowledgeCatalogModel(
            entry_group="", storage_uri="gs://bucket/imports/"
        ),
    )
    with pytest.raises(RuntimeError, match="requires 'entry_group'"):
        create_dbt_task(
            get_operator=adapter_imports.get_python_operator,
            action=action_no_group,
            pipeline=pipeline,
            dag=sample_dag,
        )


@pytest.fixture
def dbt_k8s_action_minimal() -> DBTActionModel:
    """Returns a minimal isolated DBTActionModel."""
    return DBTActionModel(
        name="dbt_k8s_run",
        depends_on=[],
        execution_timeout=None,
        trigger_rule="all_success",
        type="dbt_pipeline",
        engine="dbt",
        execution_mode="isolated",
        source=DbtIsolatedExecutionModel(
            project_directory_path="gs://example-bucket/bundle/dbt_project/",
            custom_image_uri=(
                "us-docker.pkg.dev/my-proj/dbt-repo/dbt-executor:latest"
            ),
        ),
    )


def _run_kpo_runner_with_stubs(
    tmp_path,
    task,
    *,
    gcloud_body: str,
    dbt_body: str,
    dbt_executable: str = "dbt",
    extra_env: dict[str, str] | None = None,
    read_only_cwd: bool = False,
) -> subprocess.CompletedProcess[str]:
    """Executes a dbt KPO task's runner script against stub gcloud and dbt binaries."""
    bin_dir = tmp_path / "bin"
    work_dir = tmp_path / "work"
    bin_dir.mkdir(exist_ok=True)
    work_dir.mkdir(exist_ok=True)

    for name, body in (("gcloud", gcloud_body), (dbt_executable, dbt_body)):
        script = bin_dir / name
        script.write_text(body, encoding="utf-8")
        script.chmod(script.stat().st_mode | stat.S_IEXEC)

    env = os.environ.copy()
    env.update({e.name: e.value for e in task.env_vars})
    if extra_env:
        env.update(extra_env)
    env["PATH"] = f"{bin_dir}:{env.get('PATH', '')}"

    if read_only_cwd:
        work_dir.chmod(0o555)
    try:
        return subprocess.run(
            [*task.cmds, *task.arguments],
            cwd=work_dir,
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    finally:
        if read_only_cwd:
            work_dir.chmod(0o755)


def test_create_dbt_task_dispatches_to_kubernetes_pod_operator(
    dbt_k8s_action_minimal,
    pipeline,
    sample_dag,
    monkeypatch,
):
    """Tests create_dbt_task delegates isolated mode to KubernetesPodOperator."""
    from airflow.providers.cncf.kubernetes.operators.pod import (
        KubernetesPodOperator,
    )

    monkeypatch.delenv("GCS_BUCKET", raising=False)
    mock_get_operator = Mock()

    task = create_dbt_task(
        get_operator=mock_get_operator,
        action=dbt_k8s_action_minimal,
        pipeline=pipeline,
        dag=sample_dag,
    )

    mock_get_operator.assert_not_called()
    assert isinstance(task, KubernetesPodOperator)
    assert task.task_id == "dbt_k8s_run"
    assert task.name == "dbt-runner"
    assert task.namespace == "composer-user-workloads"
    assert (
        task.image == "us-docker.pkg.dev/my-proj/dbt-repo/dbt-executor:latest"
    )
    assert task.image_pull_policy is None
    assert task.container_resources is None
    assert task.cmds == ["python3", "-c"]
    env_vars = {e.name: e.value for e in task.env_vars}
    assert env_vars["DBT_PROJECT_GCS_PATH"] == (
        "gs://example-bucket/bundle/dbt_project"
    )
    assert "DBT_OUTPUT_GCS_URI" not in env_vars
    assert task.arguments[1:] == [
        "dbt",
        "run",
        "--project-dir",
        ".",
        "--profiles-dir",
        ".",
        "--target-path",
        "./target",
        "--log-path",
        "./logs",
    ]
    assert task.doc_md == json.dumps({"op_action_name": "dbt_k8s_run"})


def test_create_kubernetes_dbt_task_resources_timeout_and_output_uris(
    dbt_k8s_action_minimal,
    pipeline,
    sample_dag,
    monkeypatch,
):
    """Tests KPO wiring for resources, timeout, trigger rule, and GCS output URI."""
    monkeypatch.delenv("GCS_BUCKET", raising=False)
    action = replace(
        dbt_k8s_action_minimal,
        execution_timeout="900s",
        trigger_rule="one_success",
        output_gcs_uri="gs://out-bucket/outputs",
        source=replace(
            dbt_k8s_action_minimal.source,
            resources=ComputeResourcesModel(cpu="2", memory="4Gi"),
        ),
    )

    task = create_kubernetes_dbt_task(action, pipeline, dag=sample_dag)
    env_vars = {e.name: e.value for e in task.env_vars}
    assert task.container_resources is not None
    assert task.container_resources.requests == {"cpu": "2", "memory": "4Gi"}
    assert task.container_resources.limits == {"cpu": "2", "memory": "4Gi"}
    assert task.execution_timeout == timedelta(seconds=900)
    assert task.trigger_rule == "one_success"
    assert env_vars["DBT_OUTPUT_GCS_URI"].startswith("gs://out-bucket/outputs/")
    assert env_vars["DBT_OUTPUT_GCS_URI"].endswith("/")

    monkeypatch.setenv("GCS_BUCKET", "composer-fallback-bucket")
    fallback_task = create_kubernetes_dbt_task(
        replace(dbt_k8s_action_minimal, name="dbt_k8s_fallback"),
        pipeline,
        dag=sample_dag,
    )
    fallback_env = {e.name: e.value for e in fallback_task.env_vars}
    assert fallback_env["DBT_OUTPUT_GCS_URI"].startswith(
        "gs://composer-fallback-bucket/orchestration_pipelines_outputs/"
    )
    assert fallback_env["DBT_OUTPUT_GCS_URI"].endswith("/")


def test_create_kubernetes_dbt_task_with_openlineage_and_knowledge_catalog(
    dbt_k8s_action_minimal, pipeline, sample_dag, monkeypatch
):
    """Tests KPO dbt task wires OpenLineage, GCS output sync, and GA Knowledge Catalog."""
    monkeypatch.delenv("GCS_BUCKET", raising=False)
    sample_dag.doc_md = json.dumps(
        {"op_bundle": "bundle_1", "op_version": "v123", "op_pipeline": "pipe_1"}
    )
    action = replace(
        dbt_k8s_action_minimal,
        output_gcs_uri="gs://out-bucket/dbt-outputs",
        invocations=[DbtInvocationModel(command="build", select=["model_a"])],
        lineage=DbtLineageModel(
            enabled=True, namespace="analytics-dbt", transport_type="gcplineage"
        ),
        knowledge_catalog=DbtKnowledgeCatalogModel(
            entry_group="analytics-dbt-group",
            aspects_only=True,
            skip_bigquery_link=True,
            include_entry_links=False,
            async_mode=False,
        ),
    )
    task = create_kubernetes_dbt_task(action, pipeline, dag=sample_dag)
    env_vars = {e.name: e.value for e in task.env_vars}
    expected_output_uri = (
        "gs://out-bucket/dbt-outputs/"
        "bundle_1/versions/v123/pipe_1/{{ run_id }}/dbt_k8s_run/"
    )
    assert env_vars["DBT_OUTPUT_GCS_URI"] == expected_output_uri
    assert env_vars["DBT_KC_STORAGE_URI"] == (
        f"{expected_output_uri}dataplex_metadata/"
    )
    assert env_vars["DBT_KC_PROJECT_ID"] == "default-gcp-project"
    assert env_vars["DBT_KC_LOCATION"] == "europe-west1"
    assert env_vars["DBT_KC_ENTRY_GROUP"] == "analytics-dbt-group"
    assert json.loads(env_vars["DBT_KC_FLAGS"]) == [
        "--quiet",
        "--aspects-only",
        "--skip-bigquery-link",
        "--no-include-entry-links",
    ]
    assert env_vars["OPENLINEAGE_NAMESPACE"] == "analytics-dbt"
    assert env_vars["OPENLINEAGE_DBT_LOGGING"] == "WARNING"
    assert env_vars["OPENLINEAGE__TRANSPORT__TYPE"] == "gcplineage"
    assert (
        env_vars["OPENLINEAGE__TRANSPORT__PROJECT_ID"] == "default-gcp-project"
    )
    assert env_vars["OPENLINEAGE__TRANSPORT__LOCATION"] == "europe-west1"
    assert task.arguments[1:3] == ["dbt-ol", "build"]


def test_create_kubernetes_dbt_task_kc_explicit_storage_skips_output_sync(
    dbt_k8s_action_minimal,
    pipeline,
    sample_dag,
    monkeypatch,
):
    """Tests KC with explicit storage_uri and no output_gcs_uri skips target sync."""
    monkeypatch.delenv("GCS_BUCKET", raising=False)
    action = replace(
        dbt_k8s_action_minimal,
        name="dbt_k8s_kc_only",
        output_gcs_uri=None,
        knowledge_catalog=DbtKnowledgeCatalogModel(
            entry_group="kc-only-group",
            storage_uri="gs://kc-staging-bucket/metadata",
        ),
    )
    task = create_kubernetes_dbt_task(action, pipeline, dag=sample_dag)
    env_vars = {e.name: e.value for e in task.env_vars}
    assert "DBT_OUTPUT_GCS_URI" not in env_vars
    assert env_vars["DBT_KC_STORAGE_URI"] == "gs://kc-staging-bucket/metadata/"
    assert env_vars["DBT_KC_PROJECT_ID"] == "default-gcp-project"
    assert env_vars["DBT_KC_LOCATION"] == "europe-west1"
    assert env_vars["DBT_KC_ENTRY_GROUP"] == "kc-only-group"
    assert json.loads(env_vars["DBT_KC_FLAGS"]) == ["--quiet", "--async"]


def test_create_kubernetes_dbt_task_validation_errors(
    dbt_k8s_action_minimal,
    pipeline,
    sample_dag,
):
    """Tests create_kubernetes_dbt_task rejects invalid source/lineage inputs."""
    action = replace(
        dbt_k8s_action_minimal,
        source=DbtLocalExecutionModel(path="/local/dbt"),
    )
    with pytest.raises(
        RuntimeError, match="Expected DbtIsolatedExecutionModel"
    ):
        create_kubernetes_dbt_task(action, pipeline, dag=sample_dag)

    bad_lineage = replace(
        dbt_k8s_action_minimal,
        lineage=DbtLineageModel(enabled=True, transport_type="http"),
    )
    with pytest.raises(
        RuntimeError, match="OpenLineage 'http' transport requires 'url'"
    ):
        create_kubernetes_dbt_task(bad_lineage, pipeline, dag=sample_dag)


def test_kubernetes_dbt_runner_jinja_single_quotes_metachars_and_readonly_cwd(
    dbt_k8s_action_minimal,
    pipeline,
    sample_dag,
    tmp_path,
    monkeypatch,
):
    """Tests Jinja single quotes, shell/JSON metacharacters, and read-only WORKDIR."""
    monkeypatch.delenv("GCS_BUCKET", raising=False)
    marker = tmp_path / "pwned"
    tricky_param = f'O\'Reilly "Bob" \\; touch {marker} && $(id)'
    tricky_var = f"`touch {marker}` | $HOME"
    tricky_arg = f'admin", "injected": true\n\\; touch {marker}'
    action = replace(
        dbt_k8s_action_minimal,
        params={"owner": "{{ dag_run.conf['owner'] }}"},
        invocations=[
            DbtInvocationModel(
                command="run-operation",
                macro="grant_select",
                args={
                    "schema": "analytics",
                    "role": '{{ dag_run.conf["role"] }}',
                    "limit": 42,
                    "dry_run": False,
                    "nested": [{"tag": "{{ dag_run.conf['note'] }}"}],
                },
                vars={"note": "{{ dag_run.conf['note'] }}"},
                extra_args=["--store-failures"],
            )
        ],
    )
    task = create_kubernetes_dbt_task(action, pipeline, dag=sample_dag)
    task.render_template_fields(
        {
            "dag_run": types.SimpleNamespace(
                conf={
                    "owner": tricky_param,
                    "note": tricky_var,
                    "role": tricky_arg,
                }
            )
        }
    )

    args_file = tmp_path / "dbt_args.json"
    proc = _run_kpo_runner_with_stubs(
        tmp_path,
        task,
        gcloud_body="#!/bin/sh\nexit 0\n",
        dbt_body=(
            "#!/usr/bin/env python3\n"
            "import json, sys\n"
            f"open({str(args_file)!r}, 'w').write(json.dumps(sys.argv[1:]))\n"
        ),
        read_only_cwd=True,
    )
    assert proc.returncode == 0, proc.stderr
    assert not marker.exists()
    received_args = json.loads(args_file.read_text(encoding="utf-8"))
    args_idx = received_args.index("--args")
    assert json.loads(received_args[args_idx + 1]) == {
        "schema": "analytics",
        "role": tricky_arg,
        "limit": 42,
        "dry_run": False,
        "nested": [{"tag": tricky_var}],
    }
    vars_idx = received_args.index("--vars")
    assert json.loads(received_args[vars_idx + 1]) == {
        "owner": tricky_param,
        "note": tricky_var,
    }
    assert args_idx < vars_idx
    assert received_args[-1] == "--store-failures"


@pytest.mark.parametrize(
    (
        "use_openlineage",
        "download_rc",
        "dbt_rc",
        "create_artifacts",
        "upload_rc",
        "kc_rc",
        "expected_rc",
        "expect_dbt",
        "expect_sync",
        "expect_kc",
    ),
    [
        (False, 0, 0, True, 0, 0, 0, True, True, True),
        (False, 0, 2, True, 0, 0, 2, True, True, True),
        (False, 0, 2, False, 0, 0, 2, True, False, False),
        (True, 0, 0, True, 0, 0, 0, True, True, True),
        (True, 1, 0, True, 0, 0, 1, False, False, False),
        (True, 0, 2, True, 0, 0, 2, True, True, True),
        (True, 0, 2, True, 0, 3, 2, True, True, True),
        (True, 0, 0, True, 0, 3, 3, True, True, True),
        (True, 0, 0, False, 0, 0, 0, True, False, False),
        (True, 0, 0, True, 1, 0, 0, True, True, True),
    ],
    ids=[
        "dbt_ok",
        "dbt_fail_with_artifacts",
        "dbt_fail_no_stale_artifacts",
        "ol_ok",
        "ol_download_fail",
        "ol_dbt_fail",
        "ol_dbt_and_kc_fail_dbt_precedence",
        "ol_kc_fail_only",
        "ol_no_artifacts_skip_sync_and_kc",
        "ol_upload_warn_continues_kc",
    ],
)
def test_kubernetes_dbt_runner_execution_and_single_upload(
    dbt_k8s_action_minimal,
    pipeline,
    sample_dag,
    tmp_path,
    monkeypatch,
    use_openlineage,
    download_rc,
    dbt_rc,
    create_artifacts,
    upload_rc,
    kc_rc,
    expected_rc,
    expect_dbt,
    expect_sync,
    expect_kc,
):
    """Executes the dbt KPO runner against stub gcloud and dbt/dbt-ol binaries."""
    monkeypatch.delenv("GCS_BUCKET", raising=False)
    action = replace(
        dbt_k8s_action_minimal,
        output_gcs_uri="gs://out-bucket/outputs/",
        invocations=[DbtInvocationModel(command="build")],
        lineage=(
            DbtLineageModel(enabled=True, namespace="test-ns")
            if use_openlineage
            else None
        ),
        knowledge_catalog=DbtKnowledgeCatalogModel(
            entry_group="test-dbt-group",
            include_entry_links=False,
        ),
    )
    task = create_kubernetes_dbt_task(action, pipeline, dag=sample_dag)
    log_file = tmp_path / "calls.log"
    executable = "dbt-ol" if use_openlineage else "dbt"

    artifact_cmd = (
        'mkdir -p ./target ./logs && echo "{}" > ./target/manifest.json '
        '&& echo "log" > ./logs/dbt.log'
        if create_artifacts
        else "true"
    )
    proc = _run_kpo_runner_with_stubs(
        tmp_path,
        task,
        dbt_executable=executable,
        gcloud_body=(
            "#!/bin/sh\n"
            f'echo "gcloud $*" >> "{log_file}"\n'
            'if [ "$1" = "storage" ] && [ "$2" = "cp" ] && [ "$3" = "--recursive" ]; then\n'
            '    mkdir -p ./target ./logs && echo "stale" > ./target/manifest.json && echo "stale" > ./logs/dbt.log\n'
            f"    exit {download_rc}\n"
            "fi\n"
            'if [ "$1" = "dataplex" ]; then\n'
            f"    exit {kc_rc}\n"
            "fi\n"
            f"exit {upload_rc}\n"
        ),
        dbt_body=(
            "#!/bin/sh\n"
            f'echo "{executable} $*" >> "{log_file}"\n'
            f'echo "OL_NS=$OPENLINEAGE_NAMESPACE OL_TYPE=$OPENLINEAGE__TRANSPORT__TYPE OL_LOG=$OPENLINEAGE_DBT_LOGGING" >> "{log_file}"\n'
            f"{artifact_cmd}\n"
            f"exit {dbt_rc}\n"
        ),
        extra_env={
            "DBT_OUTPUT_GCS_URI": "gs://out-bucket/outputs/run1/",
            "DBT_KC_STORAGE_URI": "gs://out-bucket/outputs/run1/dataplex_metadata/",
        },
    )

    assert proc.returncode == expected_rc
    lines = log_file.read_text(encoding="utf-8").splitlines()
    assert any("gcloud storage cp --recursive" in line for line in lines)
    assert any(f"{executable} build" in line for line in lines) is expect_dbt
    if expect_dbt and use_openlineage:
        assert any(
            "OL_NS=test-ns OL_TYPE=gcplineage OL_LOG=WARNING" in line
            for line in lines
        )
    upload_lines = [
        line
        for line in lines
        if line.startswith("gcloud storage cp ") and "--recursive" not in line
    ]
    if expect_sync:
        assert upload_lines == [
            "gcloud storage cp ./target/manifest.json ./logs/dbt.log "
            "gs://out-bucket/outputs/run1/"
        ]
        if upload_rc:
            assert "Warning: Failed to sync dbt artifacts" in proc.stderr
    else:
        assert upload_lines == []
    assert (
        any(
            "gcloud dataplex dbt metadata-jobs create "
            "--project=default-gcp-project --location=europe-west1 "
            "--artifacts-path=./target --entry-group=test-dbt-group "
            "--storage-uri=gs://out-bucket/outputs/run1/dataplex_metadata/ "
            "--quiet --no-include-entry-links --async" in line
            for line in lines
        )
        is expect_kc
    )
    if expect_dbt and not create_artifacts:
        assert "Skipping Knowledge Catalog metadata ingestion" in proc.stderr


def test_kubernetes_dbt_runner_short_circuits_on_invocation_failure(
    dbt_k8s_action_minimal,
    pipeline,
    sample_dag,
    tmp_path,
    monkeypatch,
):
    """Tests runner stops executing subsequent invocations after a non-zero exit."""
    monkeypatch.delenv("GCS_BUCKET", raising=False)
    action = replace(
        dbt_k8s_action_minimal,
        invocations=[
            DbtInvocationModel(command="deps"),
            DbtInvocationModel(command="build"),
        ],
    )
    task = create_kubernetes_dbt_task(action, pipeline, dag=sample_dag)
    log_file = tmp_path / "calls.log"
    proc = _run_kpo_runner_with_stubs(
        tmp_path,
        task,
        gcloud_body="#!/bin/sh\nexit 0\n",
        dbt_body=f'#!/bin/sh\necho "dbt $1" >> "{log_file}"\nexit 2\n',
    )
    assert proc.returncode == 2
    assert log_file.read_text(encoding="utf-8").splitlines() == ["dbt deps"]


@pytest.fixture
def orch_action_full() -> OrchestrationPipelineActionModel:
    """Returns an OrchestrationPipelineActionModel with all parameters."""
    return OrchestrationPipelineActionModel(
        name="trigger_target_pipeline",
        type="orchestration_pipeline",
        pipeline_id="target_pipeline_base",
        bundle_id="bundle_xyz",
        wait_for_completion=True,
        depends_on=None,
        execution_timeout="1h",
        trigger_rule="all_success",
    )


@pytest.fixture
def orch_action_minimal(
    orch_action_full: OrchestrationPipelineActionModel,
) -> OrchestrationPipelineActionModel:
    """Returns an OrchestrationPipelineActionModel with minimal parameters."""
    return replace(
        orch_action_full,
        name="trigger_minimal",
        bundle_id=None,
        wait_for_completion=None,
        execution_timeout=None,
    )


def test_creates_orchestration_task_with_full_params(
    orch_action_full,
    pipeline,
    sample_dag,
):
    """Tests creating trigger task with full parameters and Jinja template."""
    expected_template = "{{ resolve_latest_pipeline_dag_id(params.target_pipeline_id, params.bundle_id) }}"  # noqa: E501
    expected_params = {
        "target_pipeline_id": "target_pipeline_base",
        "bundle_id": "bundle_xyz",
    }

    result = create_orchestration_pipeline_trigger_task(
        get_operator=adapter_imports.get_trigger_dagrun_operator,
        action=orch_action_full,
        pipeline=pipeline,
        dag=sample_dag,
    )

    assert isinstance(result, adapter_imports.get_trigger_dagrun_operator())
    assert result.task_id == "trigger_target_pipeline"
    assert result.wait_for_completion is True
    assert result.execution_timeout == timedelta(hours=1)
    assert result.trigger_rule == "all_success"
    assert result.doc_md == json.dumps(
        {"op_action_name": "trigger_target_pipeline"}
    )
    assert result.dag == sample_dag
    assert result.trigger_dag_id == expected_template
    assert dict(result.params) == expected_params


def test_creates_orchestration_task_with_minimal_params(
    orch_action_minimal,
    pipeline,
    sample_dag,
):
    """Tests creating trigger task with fallback defaults."""
    result = create_orchestration_pipeline_trigger_task(
        get_operator=adapter_imports.get_trigger_dagrun_operator,
        action=orch_action_minimal,
        pipeline=pipeline,
        dag=sample_dag,
    )

    assert result.wait_for_completion is False
    assert result.execution_timeout is None
    assert result.trigger_rule == "all_success"
    assert result.params["bundle_id"] is None


@pytest.fixture
def dataform_action_full() -> DataformActionModel:
    """Returns a fully configured DataformActionModel."""
    return DataformActionModel(
        name="dataform_run_full",
        type="dataform_pipeline",
        execution_mode="service",
        depends_on=None,
        execution_timeout="45m",
        trigger_rule="all_success",
        dataform_service_config=DataformServiceModel(
            repository_id="my_dataform_repo",
            workflow_invocation={
                "compilationResult": "projects/.../compilationResults/123"
            },
        ),
    )


@pytest.fixture
def dataform_action_minimal(
    dataform_action_full: DataformActionModel,
) -> DataformActionModel:
    """Returns a DataformActionModel with minimal optional parameters."""
    return replace(
        dataform_action_full,
        name="dataform_run_minimal",
        execution_timeout=None,
        dataform_service_config=DataformServiceModel(
            repository_id="my_minimal_repo",
            workflow_invocation={
                "compilationResult": "projects/.../compilationResults/456"
            },
        ),
    )


def test_creates_dataform_task_with_full_params(
    dataform_action_full,
    pipeline,
    sample_dag,
):
    """Tests creating service Dataform task with all parameters configured."""
    from airflow.providers.google.cloud.operators.dataform import (
        DataformCreateWorkflowInvocationOperator,
    )

    result = create_service_dataform_task(
        action=dataform_action_full, pipeline=pipeline, dag=sample_dag
    )

    assert isinstance(result, DataformCreateWorkflowInvocationOperator)
    assert result.task_id == "dataform_run_full"
    assert result.project_id == "default-gcp-project"
    assert result.region == "europe-west1"
    assert result.execution_timeout == timedelta(minutes=45)
    assert result.repository_id == "my_dataform_repo"
    assert result.workflow_invocation == {
        "compilationResult": "projects/.../compilationResults/123"
    }
    assert result.trigger_rule == "all_success"
    assert result.doc_md == json.dumps({"op_action_name": "dataform_run_full"})
    assert result.dag == sample_dag


def test_creates_dataform_task_with_minimal_params(
    dataform_action_minimal,
    pipeline,
    sample_dag,
):
    """Tests creating service Dataform task with minimal parameters."""
    result = create_service_dataform_task(
        action=dataform_action_minimal,
        pipeline=pipeline,
        dag=sample_dag,
    )

    assert result.execution_timeout is None
    assert result.trigger_rule == "all_success"


def test_create_dataform_task_delegates_to_local_when_execution_mode_is_local(
    dataform_action_full, pipeline, sample_dag
):
    """Tests create_dataform_task creates local pod operator in local mode."""
    from airflow.providers.cncf.kubernetes.operators.pod import (
        KubernetesPodOperator,
    )

    mock_variable = Mock()
    mock_variable.get.return_value = "gs://override-bucket/path"
    mock_get_variable = Mock(return_value=mock_variable)
    action = replace(
        dataform_action_full,
        name="local_dataform_action",
        execution_mode="local",
        dataform_project_path="gs://default-bucket/path",
    )

    result = create_dataform_task(
        mock_get_variable, action, pipeline, sample_dag
    )

    mock_get_variable.assert_called_once_with()
    mock_variable.get.assert_called_once_with(
        "dataform_gcs_path", "gs://default-bucket/path"
    )
    assert isinstance(result, KubernetesPodOperator)
    assert result.task_id == "local_dataform_action"
    assert result.dag == sample_dag


def test_create_dataform_task_delegates_to_service_in_service_mode(
    dataform_action_full, pipeline, sample_dag
):
    """Tests create_dataform_task creates service operator in service mode."""
    from airflow.providers.google.cloud.operators.dataform import (
        DataformCreateWorkflowInvocationOperator,
    )

    mock_get_variable = Mock()

    result = create_dataform_task(
        mock_get_variable, dataform_action_full, pipeline, sample_dag
    )

    mock_get_variable.assert_not_called()
    assert isinstance(result, DataformCreateWorkflowInvocationOperator)
    assert result.task_id == "dataform_run_full"
    assert result.repository_id == "my_dataform_repo"
    assert result.dag == sample_dag


@pytest.fixture
def config_with_values() -> DataformServiceModel:
    """Returns an action configuration object with explicit values set."""
    return DataformServiceModel(
        workflow_invocation={},
        region="us-central1",
        project_id="specific-gcp-project",
    )


@pytest.fixture
def config_missing_values(
    config_with_values: DataformServiceModel,
) -> DataformServiceModel:
    """Returns an action configuration object with missing/empty values."""
    return replace(
        config_with_values,
        region=None,
        project_id="",
    )


def test_returns_value_from_config_obj_when_present(
    config_with_values, pipeline
):
    """Tests _get_config_or_default returns value from config when present."""
    result = _get_config_or_default(
        config_obj=config_with_values,
        pipeline=pipeline,
        action_attribute="region",
    )

    assert result == "us-central1"


def test_falls_back_to_pipeline_when_value_is_falsy(
    config_missing_values, pipeline
):
    """Tests fallback to pipeline when config value is None or deleted."""
    result = _get_config_or_default(
        config_obj=config_missing_values,
        pipeline=pipeline,
        action_attribute="region",
    )

    assert result == "europe-west1"


def test_falls_back_using_custom_pipeline_attribute(
    config_missing_values, pipeline
):
    """Tests fallback using custom pipeline_attribute when config is empty."""
    result = _get_config_or_default(
        config_obj=config_missing_values,
        pipeline=pipeline,
        action_attribute="project_id",
        pipeline_attribute="project",
    )

    assert result == "default-gcp-project"


def test_handles_completely_missing_attribute(config_missing_values, pipeline):
    """Tests fallback when attribute does not exist on config object."""
    result = _get_config_or_default(
        config_obj=config_missing_values,
        pipeline=pipeline,
        action_attribute="project",
    )

    assert result == "default-gcp-project"


def test_upload_inline_query_to_gcs_raises_when_bucket_missing(sample_dag):
    """Tests ValueError raised when gcs_bucket is empty."""
    with pytest.raises(ValueError, match="GCS bucket must be specified"):
        _upload_inline_query_to_gcs(sample_dag, "SELECT 1", "", Mock())


@pytest.fixture
def mock_upload_inline_query():
    """Mocks _upload_inline_query_to_gcs in task_utils."""
    with patch(
        f"{MODULE_PATH}._upload_inline_query_to_gcs",
        return_value="gs://bucket/query.sql",
        autospec=True,
    ) as mock:
        yield mock


@pytest.mark.usefixtures("mock_upload_inline_query")
def test_create_batch_inline_sql_execute_raises_on_invalid_batch(sample_dag):
    """Tests execute re-raises AttributeError when batch is not a dict."""
    operator_cls = get_dataproc_create_batch_inline_sql_operator_class()
    operator = operator_cls(
        task_id="test_batch_op",
        query="SELECT 1;",
        gcs_bucket="bucket",
        region="us-central1",
        project_id="proj",
        batch={},
        dag=sample_dag,
    )
    operator.batch = object()

    with pytest.raises(AttributeError):
        operator.execute({})


@pytest.mark.usefixtures("mock_upload_inline_query")
def test_submit_job_inline_sql_execute_raises_on_invalid_job(sample_dag):
    """Tests execute re-raises AttributeError when job is not a dict."""
    operator_cls = get_dataproc_submit_job_inline_sql_operator_class()
    operator = operator_cls(
        task_id="test_job_op",
        query="SELECT 1;",
        gcs_bucket="bucket",
        region="us-central1",
        project_id="proj",
        job={},
        dag=sample_dag,
    )
    operator.job = object()

    with pytest.raises(AttributeError):
        operator.execute({})


@pytest.fixture
def serverless_sql_action() -> DataprocOperatorActionModel:
    """Returns a serverless SQL DataprocOperatorActionModel."""
    return DataprocOperatorActionModel(
        name="sql_batch_task",
        type="sql",
        region="us-central1",
        engine=EngineModel(engine_type="dataproc-serverless"),
        params={"var1": "val1"},
        query=None,
        filename="gs://bucket/script.sql",
        config=DataprocCreateBatchOperatorConfigurationModel(
            resource_profile=ResourceProfile(
                runtime_config={},
                environment_config={},
            )
        ),
        depends_on=None,
        execution_timeout=None,
        trigger_rule="all_success",
        labels={},
    )


def test_create_batch_operator_sql_with_params_and_filename(
    serverless_sql_action, pipeline, sample_dag
):
    """Tests batch SQL task with query_variables and filename."""
    task = create_dataproc_create_batch_operator_task(
        serverless_sql_action, pipeline, dag=sample_dag
    )

    assert task.batch["spark_sql_batch"]["query_variables"] == {"var1": "val1"}
    assert (
        task.batch["spark_sql_batch"]["query_file_uri"]
        == "gs://bucket/script.sql"
    )


@pytest.fixture
def bq_operation_action() -> BqOperationActionModel:
    """Returns a BqOperationActionModel with query parameters."""
    return BqOperationActionModel(
        name="bq_param_task",
        type="operation",
        engine="bq",
        filename=None,
        query="SELECT @param1",
        params={"param1": "value1"},
        labels={"env": "dev"},
        config=BqOperationConfigurationModel(
            location="US",
            destination_table=None,
        ),
        depends_on=None,
        execution_timeout=None,
        trigger_rule="all_success",
    )


def test_create_bq_operation_task_with_params(
    bq_operation_action, pipeline, sample_dag
):
    """Tests create_bq_operation_task builds queryParameters from params."""
    task = create_bq_operation_task(
        bq_operation_action, pipeline, dag=sample_dag
    )

    query_params = task.configuration["query"]["queryParameters"]
    assert query_params == [
        {
            "name": "param1",
            "parameterType": {"type": "STRING"},
            "parameterValue": {"value": "value1"},
        }
    ]


@patch(
    "orchestration_pipelines_lib.dag_generator.airflow_adapters."
    "common_utils.task_utils.FileManager"
)
def test_create_bq_operation_task_interpolates_params_in_sql_file_at_runtime(
    mock_file_manager_cls, bq_operation_action, pipeline, sample_dag
):
    """Tests `${param}` interpolation is deferred from parse time to pre_execute."""
    sql_content = (
        "ASSERT (\n"
        "  SELECT COUNT(*) > 0\n"
        "  FROM `${project}.${dataset}.${orders_table}` o\n"
        "  JOIN `${project}.${dataset}.${users_table}` u\n"
        "    ON o.user_id = u.id\n"
        "  WHERE o.status = @status\n"
        "    AND o.dt = '{{ ds }}'\n"
        "    AND o.note != '${untouched_var}'\n"
        ") AS 'Expected matching orders';"
    )
    mock_fm = MagicMock()
    mock_fm.read.return_value = sql_content
    mock_file_manager_cls.return_value = mock_fm

    action = replace(
        bq_operation_action,
        query=None,
        filename="queries/assert_orders.sql",
        params={
            "project": "my-gcp-project",
            "dataset": "analytics_dev",
            "orders_table": "orders",
            "users_table": "users",
            "status": "Complete",
        },
    )

    task = create_bq_operation_task(action, pipeline, dag=sample_dag)

    mock_fm.read.assert_called_once_with("queries/assert_orders.sql")
    # Parse time leaves SQL untouched so dag-processor avoids regex work.
    assert task.configuration["query"]["query"] == sql_content
    assert len(task.configuration["query"]["queryParameters"]) == 5

    clone = task.prepare_for_execution()
    assert clone.sql == sql_content  # Prime cached_property before pre_execute.
    clone.pre_execute({})
    expected_sql = (
        "ASSERT (\n"
        "  SELECT COUNT(*) > 0\n"
        "  FROM `my-gcp-project.analytics_dev.orders` o\n"
        "  JOIN `my-gcp-project.analytics_dev.users` u\n"
        "    ON o.user_id = u.id\n"
        "  WHERE o.status = @status\n"
        "    AND o.dt = '{{ ds }}'\n"
        "    AND o.note != '${untouched_var}'\n"
        ") AS 'Expected matching orders';"
    )
    assert clone.configuration["query"]["query"] == expected_sql
    assert clone.sql == expected_sql
    # Shallow clone pre_execute does not mutate the original DAG task config.
    assert task.configuration["query"]["query"] == sql_content


def test_create_bq_operation_task_interpolates_inline_query_single_pass(
    bq_operation_action: BqOperationActionModel,
    pipeline: PipelineModel,
    sample_dag: DAG,
) -> None:
    """Tests inline `${param}` interpolation runs single-pass in pre_execute."""
    raw_query = (
        "CREATE TABLE IF NOT EXISTS "
        "`${my-project}.${dataset}.orders_{{ dataset }}` "
        "AS SELECT * FROM src WHERE note = '${a}'"
    )
    action = replace(
        bq_operation_action,
        query=raw_query,
        params={
            "my-project": "prod-proj",
            "dataset": "raw_ds",
            "a": "${b}",
            "b": "should_not_cascade",
        },
    )

    task = create_bq_operation_task(action, pipeline, dag=sample_dag)

    assert task.configuration["query"]["query"] == raw_query
    assert "writeDisposition" not in task.configuration["query"]
    assert "createDisposition" not in task.configuration["query"]

    task.pre_execute({})

    assert task.configuration["query"]["query"] == (
        "CREATE TABLE IF NOT EXISTS "
        "`prod-proj.raw_ds.orders_{{ dataset }}` "
        "AS SELECT * FROM src WHERE note = '${b}'"
    )


def test_create_bq_operation_task_raises_on_invalid_destination_table(
    bq_operation_action, pipeline, sample_dag
):
    """Tests RuntimeError raised when destination_table is invalid."""
    action = replace(
        bq_operation_action,
        name="bq_invalid_dest",
        config=BqOperationConfigurationModel(
            location="US",
            destination_table="only_two.parts",
        ),
    )

    with pytest.raises(
        RuntimeError,
        match=(
            "Failed to create task for action 'bq_invalid_dest': "
            "destinationTable should be"
        ),
    ) as exc_info:
        create_bq_operation_task(action, pipeline, dag=sample_dag)

    assert isinstance(exc_info.value.__cause__, ValueError)


def test_bq_operator_renders_jinja_in_sql_and_params(
    bq_operation_action: BqOperationActionModel,
    pipeline: PipelineModel,
    sample_dag: DAG,
) -> None:
    """Preserves Airflow Jinja rendering in SQL query and queryParameters."""
    action = replace(
        bq_operation_action,
        query="SELECT @ds_p FROM `p.d.t` WHERE dt = '{{ ds }}'",
        params={"ds_p": "{{ ds }}", "uval": "{{ dag_run.conf.uval }}"},
    )
    task = create_bq_operation_task(action, pipeline, dag=sample_dag)
    context = {
        "ds": "2026-10-22",
        "dag_run": types.SimpleNamespace(
            conf={"uval": "'; DROP TABLE users; --"}
        ),
        "params": {},
    }

    task.render_template_fields(context)

    assert (
        task.configuration["query"]["query"]
        == "SELECT @ds_p FROM `p.d.t` WHERE dt = '2026-10-22'"
    )
    assert task.configuration["query"]["queryParameters"] == [
        {
            "name": "ds_p",
            "parameterType": {"type": "STRING"},
            "parameterValue": {"value": "2026-10-22"},
        },
        {
            "name": "uval",
            "parameterType": {"type": "STRING"},
            "parameterValue": {"value": "'; DROP TABLE users; --"},
        },
    ]


@pytest.mark.parametrize(
    "evil_dataset",
    [
        "evil; DROP TABLE x",
        "evil--ds",
        "a.b",
        "evil`tbl",
        "",
        "a" * 1025,
    ],
)
def test_bq_operator_rejects_malicious_rendered_destination_table_at_pre_execute(
    evil_dataset: str,
    bq_operation_action: BqOperationActionModel,
    pipeline: PipelineModel,
    sample_dag: DAG,
) -> None:
    """Rejects unsafe rendered destinationTable segments in pre_execute()."""
    action = replace(
        bq_operation_action,
        query="SELECT 1",
        config=replace(
            bq_operation_action.config,
            destination_table="my-proj.{{ dag_run.conf.dataset }}.orders",
        ),
    )
    task = create_bq_operation_task(action, pipeline, dag=sample_dag)
    context = {
        "dag_run": types.SimpleNamespace(conf={"dataset": evil_dataset}),
        "params": {},
    }
    task.render_template_fields(context)

    with pytest.raises(ValueError, match="datasetId"):
        task.pre_execute(context)


def test_bq_operator_allows_valid_rendered_destination_table_at_pre_execute(
    bq_operation_action: BqOperationActionModel,
    pipeline: PipelineModel,
    sample_dag: DAG,
) -> None:
    """Allows safe rendered destinationTable segments through pre_execute()."""
    action = replace(
        bq_operation_action,
        query="SELECT 1",
        config=replace(
            bq_operation_action.config,
            destination_table="my-proj.{{ dag_run.conf.dataset }}.orders",
        ),
    )
    task = create_bq_operation_task(action, pipeline, dag=sample_dag)
    context = {
        "dag_run": types.SimpleNamespace(conf={"dataset": "analytics_prod"}),
        "params": {},
    }

    task.render_template_fields(context)
    task.pre_execute(context)

    assert task.configuration["query"]["destinationTable"] == {
        "projectId": "my-proj",
        "datasetId": "analytics_prod",
        "tableId": "orders",
    }


@pytest.mark.parametrize(
    "ds_nodash",
    [
        "20261203",
        "__NULL__",
        "__UNPARTITIONED__",
        "-100",
    ],
)
def test_bq_operator_allows_valid_jinja_partition_decorator_at_pre_execute(
    ds_nodash: str,
    bq_operation_action: BqOperationActionModel,
    pipeline: PipelineModel,
    sample_dag: DAG,
) -> None:
    """Allows valid rendered Jinja partition decorators in pre_execute()."""
    action = replace(
        bq_operation_action,
        query="SELECT 1",
        config=replace(
            bq_operation_action.config,
            destination_table="my-proj.my_ds.orders${{ ds_nodash }}",
        ),
    )
    task = create_bq_operation_task(action, pipeline, dag=sample_dag)
    context = {
        "ds_nodash": ds_nodash,
        "params": {},
    }

    task.render_template_fields(context)
    task.pre_execute(context)

    assert task.configuration["query"]["destinationTable"] == {
        "projectId": "my-proj",
        "datasetId": "my_ds",
        "tableId": f"orders${ds_nodash}",
    }


@pytest.mark.parametrize(
    "ds_nodash",
    [
        "20261203; DROP TABLE x",
        "bad",
        "2026$1",
        "",
    ],
)
def test_bq_operator_rejects_malicious_jinja_partition_decorator_at_pre_execute(
    ds_nodash: str,
    bq_operation_action: BqOperationActionModel,
    pipeline: PipelineModel,
    sample_dag: DAG,
) -> None:
    """Rejects unsafe rendered Jinja partition decorators in pre_execute()."""
    action = replace(
        bq_operation_action,
        query="SELECT 1",
        config=replace(
            bq_operation_action.config,
            destination_table="my-proj.my_ds.orders${{ ds_nodash }}",
        ),
    )
    task = create_bq_operation_task(action, pipeline, dag=sample_dag)
    context = {
        "ds_nodash": ds_nodash,
        "params": {},
    }
    task.render_template_fields(context)

    with pytest.raises(ValueError, match="tableId"):
        task.pre_execute(context)


@pytest.mark.parametrize(
    ("dataset_expr", "params", "conf", "expected_dataset"),
    [
        (
            "{% if params.prod %}prod_ds{% else %}dev_ds{% endif %}",
            {"prod": True},
            {},
            "prod_ds",
        ),
        (
            "{% if params.prod %}prod_ds{% else %}dev_ds{% endif %}",
            {"prod": False},
            {},
            "dev_ds",
        ),
        (
            "{%- if params.prod -%}prod_ds{%- else -%}dev_ds{%- endif -%}",
            {"prod": True},
            {},
            "prod_ds",
        ),
        (
            "{# target.dataset #}analytics_ds",
            {},
            {},
            "analytics_ds",
        ),
        (
            "{# target.dataset #}{{ dag_run.conf.dataset }}",
            {},
            {"dataset": "analytics_prod"},
            "analytics_prod",
        ),
    ],
)
def test_bq_operator_allows_valid_jinja_control_and_comment_destination_table(
    dataset_expr: str,
    params: dict[str, Any],
    conf: dict[str, Any],
    expected_dataset: str,
    bq_operation_action: BqOperationActionModel,
    pipeline: PipelineModel,
    sample_dag: DAG,
) -> None:
    """Allows valid rendered Jinja control and comment destinationTable."""
    action = replace(
        bq_operation_action,
        query="SELECT 1",
        config=replace(
            bq_operation_action.config,
            destination_table=f"my-proj.{dataset_expr}.orders",
        ),
    )
    task = create_bq_operation_task(action, pipeline, dag=sample_dag)
    context = {
        "dag_run": types.SimpleNamespace(conf=conf),
        "params": params,
    }

    task.render_template_fields(context)
    task.pre_execute(context)

    assert task.configuration["query"]["destinationTable"] == {
        "projectId": "my-proj",
        "datasetId": expected_dataset,
        "tableId": "orders",
    }


@pytest.mark.parametrize(
    ("dataset_expr", "params", "conf"),
    [
        (
            "{% if params.prod %}prod_ds{% else %}dev--bad{% endif %}",
            {"prod": False},
            {},
        ),
        (
            (
                "{% if params.prod %}{{ dag_run.conf.dataset }}"
                "{% else %}dev_ds{% endif %}"
            ),
            {"prod": True},
            {"dataset": "evil; DROP TABLE x"},
        ),
        (
            "{% if params.prod %}{% endif %}",
            {"prod": True},
            {},
        ),
        (
            "{# target.dataset #}evil--ds",
            {},
            {},
        ),
        (
            "{# target.dataset #}{{ dag_run.conf.dataset }}",
            {},
            {"dataset": "evil; DROP TABLE x"},
        ),
        (
            "{# target.dataset #}",
            {},
            {},
        ),
    ],
)
def test_bq_operator_rejects_malicious_jinja_control_and_comment_destination_table(
    dataset_expr: str,
    params: dict[str, Any],
    conf: dict[str, Any],
    bq_operation_action: BqOperationActionModel,
    pipeline: PipelineModel,
    sample_dag: DAG,
) -> None:
    """Rejects unsafe rendered Jinja control and comment destinationTable."""
    action = replace(
        bq_operation_action,
        query="SELECT 1",
        config=replace(
            bq_operation_action.config,
            destination_table=f"my-proj.{dataset_expr}.orders",
        ),
    )
    task = create_bq_operation_task(action, pipeline, dag=sample_dag)
    context = {
        "dag_run": types.SimpleNamespace(conf=conf),
        "params": params,
    }
    task.render_template_fields(context)

    with pytest.raises(ValueError, match="datasetId"):
        task.pre_execute(context)


@pytest.mark.parametrize(
    "project_id",
    [
        "google.com:my-project",
        "example.com:my-project",
        "s3ns:my-project",
        "123456789012",
    ],
)
def test_bq_operator_allows_templated_scoped_and_numeric_project(
    project_id: str,
    bq_operation_action: BqOperationActionModel,
    pipeline: PipelineModel,
    sample_dag: DAG,
) -> None:
    """Allows rendered domain-scoped and numeric projects in pre_execute()."""
    action = replace(
        bq_operation_action,
        query="SELECT 1",
        config=replace(
            bq_operation_action.config,
            destination_table="{{ params.project }}.my_ds.orders",
        ),
    )
    task = create_bq_operation_task(action, pipeline, dag=sample_dag)
    context = {"params": {"project": project_id}}

    task.render_template_fields(context)
    task.pre_execute(context)

    assert task.configuration["query"]["destinationTable"] == {
        "projectId": project_id,
        "datasetId": "my_ds",
        "tableId": "orders",
    }


_MALICIOUS_BQ_SQL_PARAM_CASES: tuple[tuple[str, str], ...] = (
    ("SELECT * FROM `my-proj.my_ds.${p}`", "orders`; DROP TABLE x"),
    ("SELECT * FROM `my-proj.my_ds.${p}`", "orders\n"),
    ("SELECT * FROM `my-proj.my_ds.${p}`", ""),
    ("SELECT * FROM `${p}`", ""),
    ("SELECT * FROM `my-proj.my_ds.${p}`", "${b}"),
    ("SELECT * FROM `my-proj.my_ds.${p}`", "orders$bad"),
    ("SELECT * FROM `p.d.t` WHERE note = '${p}'", "'; DROP TABLE x; --"),
    ('SELECT * FROM `p.d.t` WHERE note = "${p}"', 'a"b'),
    ("SELECT * FROM `p.d.t` WHERE note = '${p}'", "a\\b"),
    ("SELECT * FROM `p.d.t` WHERE note = '${p}'", "a\nb"),
    ("SELECT * FROM `p.d.t` WHERE id = ${p}", "1 OR 1=1"),
    ("SELECT * FROM `p.d.t` WHERE id = ${p}", "1; DROP TABLE x"),
    ("SELECT * FROM `p.d.t` WHERE id = ${p}", ""),
    ("SELECT * FROM `p.d.t` WHERE id = ${p}", "1--comment"),
)


@pytest.mark.parametrize(
    ("query", "param_val"),
    _MALICIOUS_BQ_SQL_PARAM_CASES,
)
def test_bq_operator_rejects_malicious_jinja_sql_params_at_pre_execute(
    query: str,
    param_val: str,
    bq_operation_action: BqOperationActionModel,
    pipeline: PipelineModel,
    sample_dag: DAG,
) -> None:
    """Rejects unsafe Jinja-rendered `${p}` values in pre_execute()."""
    action = replace(
        bq_operation_action,
        query=query,
        params={"p": "{{ dag_run.conf.p }}"},
    )
    task = create_bq_operation_task(action, pipeline, dag=sample_dag)
    context = {
        "dag_run": types.SimpleNamespace(conf={"p": param_val}),
        "params": {},
    }
    task.render_template_fields(context)

    with pytest.raises(ValueError):
        task.pre_execute(context)


def test_bq_operator_allows_valid_jinja_sql_params_and_native_uval(
    bq_operation_action: BqOperationActionModel,
    pipeline: PipelineModel,
    sample_dag: DAG,
) -> None:
    """Allows safe Jinja `${param}` values, comments, and native @uval."""
    raw_query = (
        "-- ${uval}\n"
        "SELECT @uval FROM `${proj}.${ds}.${tbl}` "
        "WHERE id = ${limit} AND tag = '${tag}' AND uri = '${uri}'"
    )
    action = replace(
        bq_operation_action,
        query=raw_query,
        params={
            "proj": "{{ params.proj }}",
            "ds": "{{ params.ds }}",
            "tbl": "{{ params.tbl }}",
            "limit": "{{ params.limit }}",
            "tag": "{{ params.tag }}",
            "uri": "{{ params.uri }}",
            "uval": "{{ dag_run.conf.uval }}",
        },
    )
    task = create_bq_operation_task(action, pipeline, dag=sample_dag)
    context = {
        "dag_run": types.SimpleNamespace(
            conf={"uval": "'; DROP TABLE users; --"}
        ),
        "params": {
            "proj": "s3ns:my-proj",
            "ds": "analytics_prod",
            "tbl": "orders$20261203",
            "limit": "42",
            "tag": "Dummy Name 2",
            "uri": "gs://my-bucket/exports/2026-12-07/*.parquet",
        },
    }

    task.render_template_fields(context)
    task.pre_execute(context)

    assert task.configuration["query"]["query"] == (
        "-- ${uval}\n"
        "SELECT @uval FROM `s3ns:my-proj.analytics_prod.orders$20261203` "
        "WHERE id = 42 AND tag = 'Dummy Name 2' "
        "AND uri = 'gs://my-bucket/exports/2026-12-07/*.parquet'"
    )
    assert task.configuration["query"]["queryParameters"][-1] == {
        "name": "uval",
        "parameterType": {"type": "STRING"},
        "parameterValue": {"value": "'; DROP TABLE users; --"},
    }


@pytest.mark.parametrize(
    ("query", "param_val"),
    _MALICIOUS_BQ_SQL_PARAM_CASES,
)
def test_bq_operator_rejects_malicious_dynamic_binding_sql_params_at_pre_execute(
    query: str,
    param_val: str,
    sample_dag: DAG,
) -> None:
    """Rejects unsafe CEL dynamic-binding `${p}` values in pre_execute()."""
    spec = {
        "modelVersion": "1.0",
        "pipelineId": "bq-dyn-hardening-test",
        "owner": "test-owner",
        "runner": "airflow",
        "defaults": {"projectId": "p", "location": "US"},
        "parameters": {"p": {"type": "string", "default": "safe"}},
        "actions": [
            {
                "sql": {
                    "name": "bq_dyn_sql",
                    "query": {"inline": query},
                    "params": {"p": "${parameters.p}"},
                    "engine": {"bigquery": {"location": "US"}},
                }
            }
        ],
    }
    proto = orchestration_pipeline_builder.OrchestrationPipelineBuilder.build(
        spec
    )
    internal_pipeline = v1_model_converter.ConverterV1ToInternal(
        file_manager.FileManager(gcs_client=MagicMock(), data_root=".")
    ).convert_to_internal_model(proto)
    action = internal_pipeline.actions[0]
    assert isinstance(action, BqOperationActionModel)
    task = create_bq_operation_task(action, internal_pipeline, dag=sample_dag)
    dag_utils._attach_runtime_metadata(
        task,
        action,
        runtime_resolver.build_runtime_pipeline_context(internal_pipeline),
    )
    runtime_resolver.register_operator_kwargs_builder(
        action_handler_registry.build_runtime_operator_kwargs
    )
    context = {
        "dag": sample_dag,
        "dag_run": types.SimpleNamespace(
            run_id="run_2026_01", conf={"p": param_val}
        ),
        "params": {},
    }

    with pytest.raises(ValueError):
        task.pre_execute(context)


@pytest.fixture
def ephemeral_sql_action() -> DataprocOperatorActionModel:
    """Returns an ephemeral cluster SQL DataprocOperatorActionModel."""
    return DataprocOperatorActionModel(
        name="ephemeral_sql",
        type="sql",
        region="us-central1",
        engine=EngineModel(
            engine_type="dataproc-gce", cluster_mode="ephemeral"
        ),
        deps_bucket="my-deps-bucket",
        params={"p1": "v1"},
        query=None,
        filename="gs://bucket/query.sql",
        config=DataprocEphemeralConfigurationModel(
            region="us-central1",
            project_id="proj",
            cluster_name="cluster",
            cluster_config={"master_config": {}},
            properties={"prop": "val"},
        ),
        impersonation_chain=None,
        depends_on=None,
        trigger_rule="all_success",
        labels={},
        execution_timeout=None,
    )


def test_dataproc_ephemeral_task_sql_with_deps_bucket_and_filename(
    ephemeral_sql_action, sample_dag
):
    """Tests ephemeral task configures deps_bucket, params, and filename."""
    dataproc_ephemeral_task(ephemeral_sql_action, dag=sample_dag)

    submit_task = sample_dag.get_task("ephemeral_sql.ephemeral_sql_submit_job")
    assert (
        ephemeral_sql_action.config.cluster_config["config_bucket"]
        == "my-deps-bucket"
    )
    assert submit_task.job["spark_sql_job"]["script_variables"] == {"p1": "v1"}
    assert (
        submit_task.job["spark_sql_job"]["query_file_uri"]
        == "gs://bucket/query.sql"
    )


@pytest.fixture
def existing_cluster_sql_action() -> DataprocOperatorActionModel:
    """Returns an existing cluster SQL DataprocOperatorActionModel."""
    return DataprocOperatorActionModel(
        name="existing_sql",
        type="sql",
        region="us-central1",
        engine=EngineModel(engine_type="dataproc-gce", cluster_mode="existing"),
        params={"p1": "v1"},
        query=None,
        filename="gs://bucket/query.sql",
        config=DataprocGceExistingClusterConfigurationModel(
            project_id="proj",
            cluster_name="cluster",
            properties={"prop": "val"},
        ),
        impersonation_chain=None,
        depends_on=None,
        trigger_rule="all_success",
        labels={},
        execution_timeout=None,
    )


def test_dataproc_existing_cluster_sql_with_params_and_filename(
    existing_cluster_sql_action, pipeline, sample_dag
):
    """Tests existing cluster SQL task with params and filename."""
    task = dataproc_existing_cluster(
        existing_cluster_sql_action, pipeline, dag=sample_dag
    )

    assert task.job["spark_sql_job"]["script_variables"] == {"p1": "v1"}
    assert (
        task.job["spark_sql_job"]["query_file_uri"] == "gs://bucket/query.sql"
    )


def _create_dataproc_sql_task_for_mode(
    engine_mode: str,
    action: DataprocOperatorActionModel,
    pipeline: PipelineModel,
    sample_dag: DAG,
) -> Any:
    """Instantiates a Dataproc SQL task for the given ``engine_mode``."""
    match engine_mode:
        case "serverless":
            return create_dataproc_create_batch_operator_task(
                action, pipeline, dag=sample_dag
            )
        case "existing":
            return dataproc_existing_cluster(action, pipeline, dag=sample_dag)
        case "ephemeral":
            dataproc_ephemeral_task(action, dag=sample_dag)
            return sample_dag.get_task(
                f"{action.name}.{action.name}_submit_job"
            )
        case _:
            raise KeyError(f"Unsupported Dataproc engine_mode: {engine_mode!r}")


def _build_dataproc_jinja_sql_task(
    engine_mode: str,
    query: str | None,
    filename: str | None,
    variable_names: tuple[str, ...],
    serverless_sql_action: DataprocOperatorActionModel,
    existing_cluster_sql_action: DataprocOperatorActionModel,
    ephemeral_sql_action: DataprocOperatorActionModel,
    pipeline: PipelineModel,
    sample_dag: DAG,
) -> Any:
    """Builds a Dataproc SQL task with Jinja template params for pre_execute."""
    base_actions = {
        "serverless": serverless_sql_action,
        "existing": existing_cluster_sql_action,
        "ephemeral": ephemeral_sql_action,
    }
    action = replace(
        base_actions[engine_mode],
        query=query,
        filename=filename,
        params={
            name: f"{{{{ dag_run.conf.{name} }}}}" for name in variable_names
        },
    )
    return _create_dataproc_sql_task_for_mode(
        engine_mode, action, pipeline, sample_dag
    )


@pytest.mark.parametrize("engine_mode", ["serverless", "existing", "ephemeral"])
@pytest.mark.parametrize(
    ("query", "filename", "variables"),
    [
        (
            "SELECT * FROM t WHERE name = '${name}' AND id = ${id}",
            None,
            {"name": "Dummy Name 2", "id": "2"},
        ),
        (
            None,
            "gs://bucket/query.sql",
            {"p1": "Dummy Name 2", "p2": "gs://bucket/data/path"},
        ),
    ],
)
def test_dataproc_sql_allows_valid_jinja_vars_in_pre_execute(
    engine_mode: str,
    query: str | None,
    filename: str | None,
    variables: dict[str, str],
    serverless_sql_action: DataprocOperatorActionModel,
    existing_cluster_sql_action: DataprocOperatorActionModel,
    ephemeral_sql_action: DataprocOperatorActionModel,
    pipeline: PipelineModel,
    sample_dag: DAG,
) -> None:
    """Allows safe Jinja-rendered Dataproc SQL variables across all engines."""
    task = _build_dataproc_jinja_sql_task(
        engine_mode,
        query,
        filename,
        tuple(variables),
        serverless_sql_action,
        existing_cluster_sql_action,
        ephemeral_sql_action,
        pipeline,
        sample_dag,
    )
    context = {
        "dag_run": types.SimpleNamespace(conf=variables),
        "params": {},
    }

    task.render_template_fields(context)
    task.pre_execute(context)

    if engine_mode == "serverless":
        assert task.batch["spark_sql_batch"]["query_variables"] == variables
    else:
        assert task.job["spark_sql_job"]["script_variables"] == variables


@pytest.mark.parametrize("engine_mode", ["serverless", "existing", "ephemeral"])
@pytest.mark.parametrize(
    ("query", "filename", "variables", "expected_match"),
    [
        (
            "SELECT * FROM t WHERE name = '${name}' AND id = ${id}",
            None,
            {"name": "evil'; DROP TABLE x", "id": "2"},
            "Invalid Dataproc SQL variable 'name'",
        ),
        (
            "SELECT * FROM t WHERE name = '${name}' AND id = ${id}",
            None,
            {"name": "${env:SECRET}", "id": "2"},
            "Invalid Dataproc SQL variable 'name'",
        ),
        (
            "SELECT * FROM t WHERE name = '${name}' AND id = ${id}",
            None,
            {"name": "ok", "id": "2 OR 1=1"},
            "Invalid SQL unquoted parameter 'id'",
        ),
        (
            None,
            "gs://bucket/query.sql",
            {"p1": "evil--x"},
            "Invalid Dataproc SQL variable 'p1'",
        ),
    ],
)
def test_dataproc_sql_rejects_unsafe_jinja_vars_in_pre_execute(
    engine_mode: str,
    query: str | None,
    filename: str | None,
    variables: dict[str, str],
    expected_match: str,
    serverless_sql_action: DataprocOperatorActionModel,
    existing_cluster_sql_action: DataprocOperatorActionModel,
    ephemeral_sql_action: DataprocOperatorActionModel,
    pipeline: PipelineModel,
    sample_dag: DAG,
) -> None:
    """Rejects unsafe Jinja-rendered Dataproc SQL variables across engines."""
    task = _build_dataproc_jinja_sql_task(
        engine_mode,
        query,
        filename,
        tuple(variables),
        serverless_sql_action,
        existing_cluster_sql_action,
        ephemeral_sql_action,
        pipeline,
        sample_dag,
    )
    context = {
        "dag_run": types.SimpleNamespace(conf=variables),
        "params": {},
    }
    task.render_template_fields(context)

    with pytest.raises(ValueError, match=expected_match):
        task.pre_execute(context)


def _build_dataproc_dynamic_sql_task(
    engine_mode: str,
    query: str | None,
    filename: str | None,
    sample_dag: DAG,
    monkeypatch: pytest.MonkeyPatch,
) -> Any:
    """Builds a Dataproc SQL task with CEL dynamic binding metadata attached."""
    engine_specs: dict[str, dict[str, Any]] = {
        "serverless": {
            "dataprocServerless": {
                "location": "us-central1",
                "resourceProfile": {"inline": {"runtimeConfig": {}}},
            }
        },
        "existing": {
            "dataprocOnGce": {
                "existingCluster": {
                    "clusterName": "test-cluster",
                    "projectId": "p",
                    "location": "us-central1",
                }
            }
        },
        "ephemeral": {
            "dataprocOnGce": {
                "ephemeralCluster": {
                    "clusterName": "eph-cluster",
                    "projectId": "p",
                    "location": "us-central1",
                    "resourceProfile": {
                        "inline": {
                            "clusterConfig": {
                                "gceClusterConfig": {"zoneUri": "us-central1-a"}
                            }
                        }
                    },
                }
            }
        },
    }
    engine_spec = engine_specs[engine_mode]

    query_spec = (
        {"path": filename} if filename is not None else {"inline": query}
    )
    spec = {
        "modelVersion": "1.0",
        "pipelineId": "dp-dyn-hardening-test",
        "owner": "test-owner",
        "runner": "airflow",
        "defaults": {"projectId": "p", "location": "us-central1"},
        "parameters": {"p": {"type": "string", "default": "1"}},
        "actions": [
            {
                "sql": {
                    "name": "dp_dyn_sql",
                    "query": query_spec,
                    "params": {"p": "${parameters.p}"},
                    "engine": engine_spec,
                }
            }
        ],
    }
    proto = orchestration_pipeline_builder.OrchestrationPipelineBuilder.build(
        spec
    )
    internal_pipeline = v1_model_converter.ConverterV1ToInternal(
        file_manager.FileManager(gcs_client=MagicMock(), data_root=".")
    ).convert_to_internal_model(proto)
    action = internal_pipeline.actions[0]
    assert isinstance(action, DataprocOperatorActionModel)
    task = _create_dataproc_sql_task_for_mode(
        engine_mode, action, internal_pipeline, sample_dag
    )
    dag_utils._attach_runtime_metadata(
        task,
        action,
        runtime_resolver.build_runtime_pipeline_context(internal_pipeline),
    )
    monkeypatch.setattr(
        runtime_resolver,
        "_default_kwargs_builder",
        action_handler_registry.build_runtime_operator_kwargs,
    )
    return task


@pytest.mark.parametrize("engine_mode", ["serverless", "existing", "ephemeral"])
@pytest.mark.parametrize(
    ("query", "filename", "param_val", "expected_match"),
    [
        (
            "SELECT * FROM t WHERE id = ${p}",
            None,
            "2 OR 1=1",
            "Invalid SQL unquoted parameter 'p'",
        ),
        (
            "SELECT * FROM t WHERE name = '${p}'",
            None,
            "{env:SECRET}",
            "Invalid Dataproc SQL variable 'p'",
        ),
        (
            None,
            "gs://bucket/query.sql",
            "evil--x",
            "Invalid Dataproc SQL variable 'p'",
        ),
    ],
)
def test_dataproc_sql_rejects_unsafe_dynamic_binding_vars_in_pre_execute(
    engine_mode: str,
    query: str | None,
    filename: str | None,
    param_val: str,
    expected_match: str,
    sample_dag: DAG,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rejects unsafe CEL dynamic-binding Dataproc SQL vars in pre_execute()."""
    task = _build_dataproc_dynamic_sql_task(
        engine_mode,
        query,
        filename,
        sample_dag,
        monkeypatch,
    )
    context = {
        "dag": sample_dag,
        "dag_run": types.SimpleNamespace(
            run_id="run_2026_01", conf={"p": param_val}
        ),
        "params": {},
    }

    with pytest.raises(ValueError, match=expected_match):
        task.pre_execute(context)


@pytest.mark.parametrize("engine_mode", ["serverless", "existing", "ephemeral"])
@pytest.mark.parametrize(
    ("query", "filename", "param_val"),
    [
        ("SELECT * FROM t WHERE id = ${p}", None, "42"),
        (None, "gs://bucket/query.sql", "Dummy Name 2"),
    ],
)
def test_dataproc_sql_allows_valid_dynamic_binding_vars_in_pre_execute(
    engine_mode: str,
    query: str | None,
    filename: str | None,
    param_val: str,
    sample_dag: DAG,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Allows safe CEL dynamic-binding Dataproc SQL vars in pre_execute()."""
    task = _build_dataproc_dynamic_sql_task(
        engine_mode,
        query,
        filename,
        sample_dag,
        monkeypatch,
    )
    context = {
        "dag": sample_dag,
        "dag_run": types.SimpleNamespace(
            run_id="run_2026_01", conf={"p": param_val}
        ),
        "params": {},
    }

    task.pre_execute(context)

    if engine_mode == "serverless":
        assert task.batch["spark_sql_batch"]["query_variables"] == {
            "p": param_val
        }
    else:
        assert task.job["spark_sql_job"]["script_variables"] == {"p": param_val}


@pytest.fixture
def mock_notebook_gcs_utils():
    """Mocks notebook runner GCS path and upload helpers."""
    with (
        patch(
            f"{MODULE_PATH}.gcs_utils.get_run_notebook_gcs_path",
            return_value="gs://fake/runner.py",
            autospec=True,
        ) as mock_get_path,
        patch(
            f"{MODULE_PATH}.gcs_utils.upload_run_notebook_if_needed",
            autospec=True,
        ) as mock_upload,
    ):
        yield mock_get_path, mock_upload


def test_dataproc_existing_cluster_pyspark_with_pyfiles(
    existing_cluster_sql_action,
    pipeline,
    sample_dag,
    mock_notebook_gcs_utils,
):
    """Tests existing cluster pyspark task sets python_file_uris and skips notebook upload."""
    mock_get_path, mock_upload = mock_notebook_gcs_utils
    action = replace(
        existing_cluster_sql_action,
        name="existing_pyspark",
        type="pyspark",
        filename="gs://bucket/main.py",
        py_files=["gs://bucket/dep1.py"],
        params=None,
    )

    task = dataproc_existing_cluster(action, pipeline, dag=sample_dag)

    assert task.job["pyspark_job"]["python_file_uris"] == [
        "gs://bucket/dep1.py"
    ]
    mock_get_path.assert_not_called()
    mock_upload.assert_not_called()


def test_dataproc_existing_cluster_notebook_uploads_wrapper(
    existing_cluster_sql_action,
    pipeline,
    sample_dag,
    mock_notebook_gcs_utils,
    monkeypatch,
):
    """Tests existing cluster notebook task resolves and uploads wrapper script."""
    monkeypatch.setenv("GCS_BUCKET", "composer-bucket")
    mock_get_path, mock_upload = mock_notebook_gcs_utils
    action = replace(
        existing_cluster_sql_action,
        name="existing_notebook",
        type="notebook",
        filename="gs://bucket/analysis.ipynb",
        params=None,
    )

    task = dataproc_existing_cluster(action, pipeline, dag=sample_dag)

    mock_get_path.assert_called_once()
    mock_upload.assert_called_once_with("gs://fake/runner.py")
    assert task.job["pyspark_job"]["main_python_file_uri"] == (
        "gs://fake/runner.py"
    )


def test_create_batch_operator_skips_wrapper_upload_for_pyspark(
    serverless_sql_action,
    pipeline,
    sample_dag,
    mock_notebook_gcs_utils,
):
    """Tests serverless batch pyspark task does not upload notebook wrapper."""
    mock_get_path, mock_upload = mock_notebook_gcs_utils
    action = replace(
        serverless_sql_action,
        name="batch_pyspark",
        type="pyspark",
        filename="gs://bucket/job.py",
        params=None,
    )

    task = create_dataproc_create_batch_operator_task(
        action, pipeline, dag=sample_dag
    )

    mock_get_path.assert_not_called()
    mock_upload.assert_not_called()
    assert task.batch["pyspark_batch"]["main_python_file_uri"] == (
        "gs://bucket/job.py"
    )


def test_create_batch_operator_uploads_wrapper_for_notebook(
    serverless_sql_action,
    pipeline,
    sample_dag,
    mock_notebook_gcs_utils,
    monkeypatch,
):
    """Tests serverless batch notebook task resolves and uploads wrapper script."""
    monkeypatch.setenv("GCS_BUCKET", "composer-bucket")
    mock_get_path, mock_upload = mock_notebook_gcs_utils
    action = replace(
        serverless_sql_action,
        name="batch_notebook",
        type="notebook",
        filename="gs://bucket/analysis.ipynb",
        params=None,
    )

    task = create_dataproc_create_batch_operator_task(
        action, pipeline, dag=sample_dag
    )

    mock_get_path.assert_called_once()
    mock_upload.assert_called_once_with("gs://fake/runner.py")
    assert task.batch["pyspark_batch"]["main_python_file_uri"] == (
        "gs://fake/runner.py"
    )


@pytest.mark.parametrize(
    ("action_name", "operator_class", "params"),
    [
        (
            "empty_action",
            "airflow.operators.empty.EmptyOperator",
            {},
        ),
        (
            "bash_action",
            "airflow.operators.bash.BashOperator",
            {"bash_command": "echo 'Hello World'"},
        ),
        (
            "trigger_action",
            "airflow.operators.trigger_dagrun.TriggerDagRunOperator",
            {"trigger_dag_id": "target_pipeline_dag"},
        ),
        (
            "sql_action",
            "airflow.providers.common.sql.operators.sql.SQLExecuteQueryOperator",
            {"sql": "SELECT 1;", "conn_id": "postgres_default"},
        ),
        (
            "http_action",
            "airflow.providers.http.operators.http.HttpOperator",
            {"endpoint": "api/v1/health", "method": "GET"},
        ),
        (
            "bigquery_action",
            (
                "airflow.providers.google.cloud.operators.bigquery."
                "BigQueryInsertJobOperator"
            ),
            {
                "configuration": {
                    "query": {
                        "query": "SELECT 1;",
                        "useLegacySql": False,
                    }
                }
            },
        ),
    ],
)
def test_create_airflow_task_standard_operators(
    action_name,
    operator_class,
    params,
    sample_dag,
    pipeline,
):
    """Tests that create_airflow_task successfully instantiates common Airflow operators."""
    action = AirflowActionModel(
        name=action_name,
        type="airflow_task",
        operator_class=operator_class,
        params=params,
        trigger_rule="all_done",
        execution_timeout="120s",
        depends_on=[],
        retry_policy=None,
    )

    task = create_airflow_task(action, pipeline, sample_dag)

    assert task.task_id == action_name
    assert task.trigger_rule == "all_done"
    assert task.execution_timeout is not None

    for param_name, param_value in params.items():
        assert hasattr(task, param_name), (
            f"Task missing parameter: {param_name}"
        )
        assert getattr(task, param_name) == param_value


def test_create_airflow_task_with_retry_policy(sample_dag, pipeline):
    from orchestration_pipelines_lib.internal_models.actions import (
        RetryPolicyModel,
        FixedDelayStrategyModel,
    )

    action = AirflowActionModel(
        name="test_retry_task",
        type="airflow_task",
        operator_class="airflow.operators.empty.EmptyOperator",
        params={},
        trigger_rule="all_done",
        execution_timeout=None,
        depends_on=[],
        retry_policy=RetryPolicyModel(
            max_retries=5,
            fixed_delay=FixedDelayStrategyModel(retry_delay="60s"),
        ),
    )

    task = create_airflow_task(action, pipeline, sample_dag)

    assert task.retries == 5
    assert task.retry_delay == timedelta(seconds=60)


def test_create_airflow_task_invalid_operator_class_raises(
    sample_dag, pipeline
):
    """Tests that invalid operator_class raises a RuntimeError."""
    action = AirflowActionModel(
        name="invalid_action",
        type="airflow_task",
        operator_class="airflow.operators.non_existent.FakeOperator",
        params={},
        trigger_rule="all_success",
        execution_timeout=None,
        depends_on=[],
        retry_policy=None,
    )

    with pytest.raises(
        RuntimeError,
        match="Failed to create task for action 'invalid_action':",
    ) as exc_info:
        create_airflow_task(action, pipeline, sample_dag)

    assert isinstance(
        exc_info.value.__cause__, (ModuleNotFoundError, AttributeError)
    )


def test_create_dataproc_operator_task_raises_on_unsupported_engine(
    existing_cluster_sql_action, pipeline, sample_dag
):
    """Tests ValueError raised for unsupported Dataproc engine_type."""
    action = replace(
        existing_cluster_sql_action,
        name="bad_engine_action",
        type="notebook",
        engine=EngineModel(engine_type="unsupported-engine"),  # type: ignore
    )

    with pytest.raises(ValueError, match="Unsupported notebook configuration"):
        create_dataproc_operator_task(action, pipeline, dag=sample_dag)


@pytest.fixture
def bq_dts_action() -> DataIngestionActionModel:
    """Returns a DataIngestionActionModel configured with runtime_params."""
    return DataIngestionActionModel(
        name="dts_runtime_params",
        type="data_ingestion",
        config=BigQueryDtsSpecModel(
            project_id="proj",
            location="US",
            transfer_config_id="cfg_123",
            requested_run_time=None,
            requested_time_range=None,
            runtime_params={
                "requested_run_time": "2026-01-01T00:00:00Z",
                "requested_time_range": {"start_time": "2026-01-01T00:00:00Z"},
            },
        ),
        depends_on=None,
        execution_timeout=None,
        trigger_rule="all_success",
    )


def test_create_bq_dts_task_uses_runtime_params_fallback(
    bq_dts_action, pipeline, sample_dag
):
    """Tests create_bq_dts_task reads run time and range from runtime_params."""
    task_group = create_bq_dts_task(bq_dts_action, pipeline, dag=sample_dag)

    assert task_group.group_id == "dts_runtime_params"


def test_create_bq_dts_task_with_retry_policy(
    bq_dts_action, pipeline, sample_dag
):
    """Tests create_bq_dts_task applies RetryPolicyModel to start_task."""
    retry_policy = RetryPolicyModel(
        max_retries=2,
        fixed_delay=FixedDelayStrategyModel(retry_delay="5m"),
    )
    action = replace(bq_dts_action, retry_policy=retry_policy)
    start_task_id = f"{action.name}.{action.name}_start"

    task_group = create_bq_dts_task(action, pipeline, dag=sample_dag)

    assert task_group.children[start_task_id].retries == 2
    assert task_group.children[start_task_id].retry_delay == timedelta(
        minutes=5
    )
    assert (
        task_group.children[start_task_id]._op_custom_retry_policy
        == retry_policy
    )


@pytest.fixture
def vertex_batch_inference_action() -> AIActionModel:
    """Returns an AIActionModel for batch inference with GCS source/dest."""
    return AIActionModel(
        name="vertex_gcs_batch",
        type="ai",
        provider="agent_platform",
        ai_action_type="batch_inference",
        config=AgentPlatformBatchInferenceSpecModel(
            project_id="proj",
            location="us-central1",
            job_display_name="job",
            model_name="model",
            instances_format="jsonl",
            predictions_format="jsonl",
            bigquery_source=None,
            gcs_source=["gs://src/input.jsonl"],
            bigquery_destination_prefix=None,
            gcs_destination_prefix="gs://dst/output",
            impersonation_chain=None,
        ),
        labels=None,
        depends_on=None,
        execution_timeout=None,
        trigger_rule="all_success",
    )


def test_create_vertex_batch_inference_task_with_gcs_source_and_dest(
    vertex_batch_inference_action, pipeline, sample_dag
):
    """Tests _create_vertex_batch_inference_task with GCS source and dest."""
    task = create_ai_task(vertex_batch_inference_action, pipeline, sample_dag)

    assert task.gcs_source == ["gs://src/input.jsonl"]
    assert task.gcs_destination_prefix == "gs://dst/output"


@pytest.fixture
def vertex_custom_job_action() -> AIActionModel:
    """Returns a full AIActionModel for Vertex AI create_and_run_custom_job."""
    return AIActionModel(
        name="run_custom_job_task",
        type="ai",
        provider="agent_platform",
        ai_action_type="create_and_run_custom_job",
        execution_timeout="2h",
        depends_on=[],
        trigger_rule="all_success",
        labels={"orchestration_pipeline": "true", "env": "prod"},
        config=AgentPlatformCreateAndRunCustomJobSpecModel(
            project_id="my-project",
            location="us-central1",
            impersonation_chain=["sa-1@project.iam.gserviceaccount.com"],
            custom_job={
                "display_name": "my_custom_training_job",
                "job_spec": {
                    "worker_pool_specs": [
                        {
                            "machine_spec": {"machine_type": "n1-standard-4"},
                            "replica_count": "1",
                        }
                    ]
                },
                "labels": {"job_label": "val1"},
            },
        ),
    )


@SKIP_IF_NO_CUSTOM_JOB
def test_create_ai_task_vertex_create_and_run_custom_job(
    vertex_custom_job_action, pipeline, sample_dag
):
    """Tests that create_ai_task creates CreateCustomJobOperator."""
    from airflow.providers.google.cloud.operators.vertex_ai import (
        custom_job as vertex_ai_custom_job,
    )

    task = create_ai_task(vertex_custom_job_action, pipeline, sample_dag)

    assert isinstance(task, vertex_ai_custom_job.CreateCustomJobOperator)
    assert task.task_id == "run_custom_job_task"
    assert task.project_id == "my-project"
    assert task.region == "us-central1"
    assert task.impersonation_chain == ["sa-1@project.iam.gserviceaccount.com"]
    assert task.execution_timeout == timedelta(hours=2)
    assert task.custom_job == {
        "display_name": "my_custom_training_job",
        "job_spec": {
            "worker_pool_specs": [
                {
                    "machine_spec": {"machine_type": "n1-standard-4"},
                    "replica_count": "1",
                }
            ]
        },
        "labels": {
            "orchestration_pipeline": "true",
            "env": "prod",
            "job_label": "val1",
        },
    }


@SKIP_IF_NO_CUSTOM_JOB
def test_create_ai_task_vertex_create_and_run_custom_job_minimal(
    vertex_custom_job_action, pipeline, sample_dag
):
    """Tests create_ai_task with minimal custom job config and no labels."""
    action = replace(
        vertex_custom_job_action,
        labels=None,
        execution_timeout=None,
        config=AgentPlatformCreateAndRunCustomJobSpecModel(
            project_id="my-project",
            location="us-central1",
            custom_job={"display_name": "minimal_custom_job"},
        ),
    )

    task = create_ai_task(action, pipeline, sample_dag)

    assert task.execution_timeout is None
    assert task.impersonation_chain is None
    assert task.custom_job == {"display_name": "minimal_custom_job"}


@SKIP_IF_NO_CUSTOM_JOB
def test_create_vertex_custom_job_task_raises_runtime_error_on_exception(
    vertex_custom_job_action,
    vertex_batch_inference_action,
    pipeline,
    sample_dag,
):
    """Tests _create_vertex_custom_job_task wraps errors in RuntimeError."""
    action = replace(
        vertex_custom_job_action,
        name="failing_custom_job",
        config=vertex_batch_inference_action.config,
    )

    with pytest.raises(
        RuntimeError,
        match="Failed to create task for action 'failing_custom_job'",
    ) as exc_info:
        create_ai_task(action, pipeline, dag=sample_dag)

    assert isinstance(exc_info.value.__cause__, TypeError)


def test_create_vertex_custom_job_task_raises_runtime_error_on_missing_operator(
    vertex_custom_job_action, pipeline, sample_dag, monkeypatch
):
    """Tests _create_vertex_custom_job_task raises RuntimeError when CreateCustomJobOperator is unavailable."""
    monkeypatch.delattr(
        "airflow.providers.google.cloud.operators.vertex_ai.custom_job.CreateCustomJobOperator",
        raising=False,
    )

    with pytest.raises(RuntimeError) as exc_info:
        create_ai_task(vertex_custom_job_action, pipeline, dag=sample_dag)

    assert (
        "The Agent Platform CreateCustomJobOperator is not available in "
        "the installed version of apache-airflow-providers-google"
    ) in str(exc_info.value)
    assert isinstance(exc_info.value.__cause__, ImportError)


def test_creates_orchestration_task_passes_action_params_as_conf(
    orch_action_full, pipeline, sample_dag
):
    """Tests trigger task forwards action.params as TriggerDagRun conf."""
    action = replace(orch_action_full, params={"env": "staging", "limit": 25})
    result = create_orchestration_pipeline_trigger_task(
        get_operator=adapter_imports.get_trigger_dagrun_operator,
        action=action,
        pipeline=pipeline,
        dag=sample_dag,
    )
    assert result.conf == {"env": "staging", "limit": 25}


def test_create_bq_operation_task_defers_all_sql_params_until_pre_execute(
    bq_operation_action, pipeline, sample_dag
):
    """Tests static and dynamic SQL params stay as `${key}` at parse time."""
    raw_query = "SELECT * FROM `${my-project}.${dataset}.orders`"
    action = replace(
        bq_operation_action,
        query=raw_query,
        params={"my-project": "prod-proj", "dataset": ""},
        dynamic_bindings={"params.dataset": "outputs.step1.value.dataset"},
    )
    task = create_bq_operation_task(action, pipeline, dag=sample_dag)
    assert task.configuration["query"]["query"] == raw_query


def test_python_script_task_user_task_kwarg_does_not_shadow_ti_task(
    pipeline, sample_dag, tmp_path, monkeypatch
):
    """Tests that user `opKwargs: {task: ...}` does not shadow `ti.task`."""
    monkeypatch.setenv("DAGS_FOLDER", str(tmp_path))
    (tmp_path / "mod.py").write_text(
        "def run(task, ti, dyn): return f'{task}:{ti}:{dyn}'\n",
        encoding="utf-8",
    )
    base_act = PythonScriptActionModel(
        name="py_shadow",
        type="script",
        filename="mod.py",
        config=PythonScriptConfigurationModel(
            python_callable="run", op_kwargs={}
        ),
        depends_on=None,
        execution_timeout=None,
        trigger_rule="all_success",
    )
    op = create_python_script_task(
        adapter_imports.get_python_operator, base_act, pipeline, sample_dag
    )
    op._op_action_model = base_act
    cloned = replace(
        base_act,
        config=PythonScriptConfigurationModel(
            python_callable="run",
            op_kwargs={"task": "etl", "ti": "usr_ti", "dyn": 7},
        ),
    )
    live_task = MagicMock(_op_action_model=cloned)
    fallback_ti = MagicMock(task=live_task)
    assert (
        op.python_callable(task="etl", ti=fallback_ti, dyn=7, extra="ignored")
        == f"etl:{fallback_ti}:7"
    )
    try:
        import airflow.sdk as ctx_mod  # pyright: ignore
    except ImportError:
        import airflow.operators.python as ctx_mod  # pyright: ignore
    with patch.object(
        ctx_mod, "get_current_context", return_value={"task": live_task}
    ):
        assert (
            op.python_callable(task="etl", ti="usr_ti", dyn=7, extra="ignored")
            == "etl:usr_ti:7"
        )


def test_create_airflow_task_filters_protected_and_synthesizes_mro_placeholders(
    pipeline, sample_dag, monkeypatch
):
    """Tests MRO placeholders (whole & per-key params), structural annotations, and AF3 MRO."""
    import sys
    import types
    from collections.abc import Callable as AbcCallable
    from typing import Any

    from airflow.models import BaseOperator

    from orchestration_pipelines_lib.dag_generator.airflow_adapters.common_utils.task_utils import (  # noqa: E501
        _get_operator_init_params,
        _placeholder_for_annotation,
    )

    assert callable(_placeholder_for_annotation(AbcCallable[..., bool]))
    assert callable(
        _placeholder_for_annotation("Callable[[dict[str, int]], bool]")
    )
    assert _placeholder_for_annotation(list[int]) == []
    assert _placeholder_for_annotation(list[dict[str, Any]]) == []
    assert _placeholder_for_annotation(dict[str, int]) == {}
    assert _placeholder_for_annotation("dict[str, bool] | None") == {}
    assert _placeholder_for_annotation("Optional[int]") == 0
    assert _placeholder_for_annotation("HttpEndpoint") == ""

    class _FakeSdkBase:
        def __init__(self, sdk_internal_required: int, **kw: Any) -> None:
            pass

    class _SdkSubOp(_FakeSdkBase):
        def __init__(self, user_arg: int, **kw: Any) -> None:
            super().__init__(sdk_internal_required=1, **kw)

    monkeypatch.setattr(
        "orchestration_pipelines_lib.dag_generator.airflow_adapters.common_utils.task_utils.BASE_OPERATOR_CLASSES",
        (BaseOperator, _FakeSdkBase),
    )
    assert list(_get_operator_init_params(_SdkSubOp)) == ["user_arg"]

    class _ParentOp(BaseOperator):
        def __init__(
            self,
            count: int,
            ratio: float,
            enabled: bool,
            items: list[int],
            handler: AbcCallable[..., bool],
            poll: float = 5.0,
            **kw,
        ):
            super().__init__(**kw)
            assert callable(handler) and isinstance(count, int)
            assert isinstance(items, list) and isinstance(poll, float)
            self.vals = (count, ratio, enabled, items, poll)

    class _ChildOp(_ParentOp):
        def __init__(self, raw, payload: dict[str, int], **kw):
            super().__init__(**kw)
            self.child_vals = (raw, payload)

    fake_mod = types.ModuleType("_fake_custom_ops")
    fake_mod.ChildOp = _ChildOp  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "_fake_custom_ops", fake_mod)

    op = create_airflow_task(
        AirflowActionModel(
            name="af_custom",
            type="airflow_task",
            operator_class="_fake_custom_ops.ChildOp",
            params={"trigger_rule": "always", "task_id": "bad", "_secret": 1},
            dynamic_bindings={"params": "outputs.up.value"},
            depends_on=None,
            execution_timeout=None,
            trigger_rule="all_success",
        ),
        pipeline,
        sample_dag,
    )
    assert (op.task_id, op.trigger_rule) == ("af_custom", "all_success")
    assert op.vals == (0, 0.0, False, [], 5.0)
    assert op.child_vals == ("", {})

    # Per-key params.<key> bindings also replace "" placeholders by annotation.
    per_key_op = create_airflow_task(
        AirflowActionModel(
            name="af_per_key",
            type="airflow_task",
            operator_class="_fake_custom_ops.ChildOp",
            params={
                "raw": "ok",
                "payload": "",
                "count": "",
                "ratio": 1.5,
                "enabled": True,
                "items": "",
                "handler": "",
                "poll": "",
            },
            dynamic_bindings={
                "params.payload": "outputs.up.value.p",
                "params.count": "parameters.c",
                "params.items": "parameters.i",
                "params.handler": "parameters.h",
                "params.poll": "parameters.poll",
            },
            depends_on=None,
            execution_timeout=None,
            trigger_rule="all_success",
        ),
        pipeline,
        sample_dag,
    )
    assert per_key_op.vals == (0, 1.5, True, [], 0.0)
    assert per_key_op.child_vals == ("ok", {})
