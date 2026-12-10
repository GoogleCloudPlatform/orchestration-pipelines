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

"""Declarative configuration action models."""

# pylint: disable=invalid-name,missing-class-docstring

from dataclasses import dataclass
from typing import Any, Literal


@dataclass
class FixedDelayStrategyModel:
    """Configuration model for Fixed Delay retry strategy."""

    retry_delay: str


@dataclass
class ExponentialBackoffStrategyModel:
    """Configuration model for Exponential Backoff retry strategy."""

    initial_delay: str
    max_delay: str | None = None
    multiplier: float = 2.0
    randomize_jitter: bool = False


@dataclass
class RetryPolicyModel:
    """Model representing retry policy configuration."""

    max_retries: int
    fixed_delay: FixedDelayStrategyModel | None = None
    exponential_backoff: ExponentialBackoffStrategyModel | None = None


@dataclass(kw_only=True)
class ActionBaseModel:
    """Base model for all action configurations."""

    name: str
    depends_on: list[str] | None
    execution_timeout: str | None
    trigger_rule: str | None
    retry_policy: RetryPolicyModel | None = None
    run_if: str | None = None
    dynamic_bindings: dict[str, str] | None = None


@dataclass
class PythonScriptConfigurationModel:
    """Configuration for Python script actions."""

    python_callable: str
    op_kwargs: dict[str, Any] | None = None


@dataclass
class PythonScriptActionModel(ActionBaseModel):
    """Action model for executing Python scripts."""

    type: Literal["script"]
    filename: str
    config: PythonScriptConfigurationModel


@dataclass
class PythonVirtualenvConfigurationModel(PythonScriptConfigurationModel):
    """Configuration for Python virtualenv actions."""

    requirements_path: str | None = None
    requirements: list[str] | None = None
    system_site_packages: bool | None = None


@dataclass
class PythonVirtualenvActionModel(ActionBaseModel):
    """Action model for executing Python in a virtualenv."""

    type: Literal["python-virtual-env"]
    filename: str
    config: PythonVirtualenvConfigurationModel


@dataclass
class ResourceProfile:
    """Resource profile settings for runtime and environment."""

    runtime_config: dict[str, Any] | None = None
    environment_config: dict[str, Any] | None = None


@dataclass
class DataprocCreateBatchOperatorConfigurationModel:
    """Configuration for Dataproc Create Batch operator."""

    resource_profile: ResourceProfile


@dataclass
class BqOperationConfigurationModel:
    """Configuration for BigQuery operation actions."""

    location: str
    destination_table: str | None = None


@dataclass
class BqOperationActionModel(ActionBaseModel):
    """Action model for BigQuery operations."""

    type: Literal["operation"]
    engine: Literal["bq"]
    config: BqOperationConfigurationModel
    query: str | None = None
    filename: str | None = None
    labels: dict[str, str] | None = None
    impersonation_chain: str | list[str] | None = None
    params: dict[str, str] | None = None
    fetch_output_value: bool = False


@dataclass
class DataprocEphemeralConfigurationModel:
    """Configuration for ephemeral Dataproc clusters."""

    region: str
    project_id: str
    cluster_name: str
    cluster_config: dict[str, Any] | None = None
    properties: dict[str, str] | None = None


@dataclass
class DataprocGceExistingClusterConfigurationModel:
    """Configuration for existing Dataproc on GCE clusters."""

    cluster_name: str
    project_id: str | None = None
    properties: dict[str, str] | None = None


@dataclass
class EngineModel:
    """Execution engine model for Dataproc actions."""

    engine_type: Literal["dataproc-gce", "dataproc-serverless"]
    cluster_mode: Literal["existing", "ephemeral"] | None = None


@dataclass
class DataprocOperatorActionModel(ActionBaseModel):
    """Action model for Dataproc operations."""

    type: Literal["notebook", "pyspark", "sql"]
    region: str
    engine: EngineModel
    filename: str | None = None
    py_files: list[str] | None = None
    query: str | None = None
    archives: list[str] | None = None
    deps_bucket: str | None = None
    labels: dict[str, str] | None = None
    params: dict[str, str] | None = None
    impersonation_chain: str | list[str] | None = None
    output_uri_prefix: str | None = None
    config: (
        DataprocGceExistingClusterConfigurationModel
        | DataprocEphemeralConfigurationModel
        | DataprocCreateBatchOperatorConfigurationModel
        | None
    ) = None


@dataclass
class DbtLocalExecutionModel:
    """Configuration for local DBT execution."""

    path: str


@dataclass
class ComputeResourcesModel:
    """Compute resource boundaries for isolated container executions."""

    cpu: str | None = None
    memory: str | None = None


@dataclass
class DbtIsolatedExecutionModel:
    """Configuration for isolated container (KPO) DBT execution."""

    project_directory_path: str
    custom_image_uri: str
    resources: ComputeResourcesModel | None = None


@dataclass
class DbtInvocationModel:
    """Configuration for a single structured DBT CLI invocation."""

    command: str
    select: list[str] | None = None
    exclude: list[str] | None = None
    vars: dict[str, str] | None = None
    full_refresh: bool = False
    fail_fast: bool = False
    threads: int | None = None
    target: str | None = None
    extra_args: list[str] | None = None
    macro: str | None = None
    args: dict[str, Any] | None = None


@dataclass
class DbtKnowledgeCatalogModel:
    """Configuration for ingesting dbt metadata into Knowledge Catalog."""

    entry_group: str
    project_id: str | None = None
    location: str | None = None
    storage_uri: str | None = None
    aspects_only: bool = False
    skip_bigquery_link: bool = False
    include_entry_links: bool = True
    async_mode: bool = True


@dataclass
class DbtLineageModel:
    """Configuration for emitting OpenLineage events via dbt-ol."""

    enabled: bool = True
    namespace: str | None = None
    transport_type: Literal["gcplineage", "http"] | None = None
    project_id: str | None = None
    location: str | None = None
    url: str | None = None
    endpoint: str | None = None
    config_path: str | None = None

    @property
    def resolved_transport_type(self) -> Literal["gcplineage", "http"]:
        """Returns the effective transport type, inferring 'http' from `url`."""
        return self.transport_type or ("http" if self.url else "gcplineage")


@dataclass
class DBTActionModel(ActionBaseModel):
    """Action model for DBT pipelines."""

    type: Literal["dbt_pipeline"]
    engine: Literal["dbt"]
    execution_mode: Literal["local", "isolated"]
    source: DbtLocalExecutionModel | DbtIsolatedExecutionModel
    params: dict[str, str] | None = None
    invocations: list[DbtInvocationModel] | None = None
    output_gcs_uri: str | None = None
    knowledge_catalog: DbtKnowledgeCatalogModel | None = None
    lineage: DbtLineageModel | None = None


@dataclass
class DataformServiceModel:
    """Configuration for executing on Dataform Service."""

    workflow_invocation: dict[str, Any]
    project_id: str | None = None
    region: str | None = None
    repository_id: str | None = None


@dataclass
class DataformActionModel(ActionBaseModel):
    """Internal model representing a Dataform action."""

    type: Literal["dataform_pipeline"]
    execution_mode: Literal["local", "service"]
    dataform_project_path: str | None = None
    dataform_service_config: DataformServiceModel | None = None
    labels: dict[str, str] | None = None
    params: dict[str, str] | None = None


@dataclass
class BigQueryDtsSpecModel:
    """BigQuery DTS spec model."""

    transfer_config_id: str
    runtime_params: dict[str, Any] | None = None
    requested_run_time: str | None = None
    requested_time_range: dict[str, str] | None = None
    impersonation_chain: str | list[str] | None = None
    project_id: str | None = None
    location: str | None = None


@dataclass
class DataIngestionActionModel(ActionBaseModel):
    """Internal model representing a Data Ingestion action."""

    type: Literal["data_ingestion"]
    config: BigQueryDtsSpecModel
    labels: dict[str, str] | None = None


@dataclass
class OrchestrationPipelineActionModel(ActionBaseModel):
    """Internal model for triggering another orchestration pipeline."""

    type: Literal["orchestration_pipeline"]
    pipeline_id: str
    bundle_id: str | None = None
    wait_for_completion: bool | None = None
    params: dict[str, Any] | None = None


@dataclass
class AgentPlatformModelUploadSpecModel:
    """Agent Platform (Vertex AI) Model Upload spec model."""

    model_name: str
    model_artifact_uri: str
    serving_container_image_uri: str
    description: str | None = None
    project_id: str | None = None
    location: str | None = None
    impersonation_chain: str | list[str] | None = None


@dataclass
class AgentPlatformBatchInferenceSpecModel:
    """Agent Platform (Vertex AI) Batch Inference spec model."""

    job_display_name: str
    model_name: str
    instances_format: str | None = None
    predictions_format: str | None = None
    bigquery_source: str | None = None
    gcs_source: str | list[str] | None = None
    bigquery_destination_prefix: str | None = None
    gcs_destination_prefix: str | None = None
    project_id: str | None = None
    location: str | None = None
    impersonation_chain: str | list[str] | None = None


@dataclass
class AgentPlatformCreateAndRunCustomJobSpecModel:
    """Agent Platform (Vertex AI) Create and Run Custom Job spec model.

    Attributes:
        custom_job: Normalized Vertex AI CustomJob configuration dictionary.
        project_id: Optional GCP project ID override.
        location: Optional GCP region/location override.
        impersonation_chain: Optional service account impersonation chain.
    """

    custom_job: dict[str, Any]
    project_id: str | None = None
    location: str | None = None
    impersonation_chain: str | list[str] | None = None


@dataclass
class AIActionModel(ActionBaseModel):
    """Internal model representing an AI action."""

    type: Literal["ai"]
    provider: Literal["agent_platform"]
    ai_action_type: Literal[
        "model_upload",
        "batch_inference",
        "create_and_run_custom_job",
    ]
    config: (
        AgentPlatformModelUploadSpecModel
        | AgentPlatformBatchInferenceSpecModel
        | AgentPlatformCreateAndRunCustomJobSpecModel
    )
    labels: dict[str, str] | None = None


@dataclass
class AirflowActionModel(ActionBaseModel):
    """Internal model representing an Airflow action."""

    type: Literal["airflow_task"]
    operator_class: str
    params: dict[str, Any] | None = None
