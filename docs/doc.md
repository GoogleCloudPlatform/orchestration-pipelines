# Orchestration Pipelines (Declarative Pipelines) - Codebase Documentation

This document provides a clean and extensive documentation of the current status
of the `orchestration-pipelines` package, focusing on the data models defined in
the protocol buffers.

Reference Codebase Path:
`../orchestration_pipelines_models/pipeline_v1_model/protos/`

**Links:** [Home (README)](../README.md) | [Changelog](../CHANGELOG.md) |
[Limitations](./limitations.md)

---

## 1. Overview

Orchestration Pipelines (formerly known as Declarative Pipelines) provide a
**YAML-based DSL** (Domain Specific Language) for defining orchestration
workflows on Google Cloud. It is designed to:

- **Abstract Underlying Infrastructure**: Users don't need to manage Dataproc
  clusters, or Dataform service details directly.
- **No-Code/Low-Code**: Define complex pipelines without writing Python/Java
  orchestration code (like Apache Airflow DAGs).
- **CI/CD Friendly**: YAML files can be easily versioned, tracked, and deployed
  via Git-based workflows.
- **Agent-Friendly**: Easy for LLMs/AI Agents to generate and modify.

---

## 2. Core Concepts

- **Pipeline (`OrchestrationPipeline`)**: The top-level definition containing
  metadata, defaults, triggers, and a list of actions.
- **Runner (`PipelineRunner`)**: The execution engine. Currently, Apache Airflow
  (`airflow`) is the only supported runner.
- **Defaults**: Common configurations shared across actions (e.g., GCP Project,
  Region).
- **Triggers**: Define how the pipeline is started (e.g., on a schedule or when
  a Pub/Sub message arrives).
- **Actions**: The individual tasks in the pipeline. Actions can depend on other
  actions, forming a Directed Acyclic Graph (DAG).
- **Engines**: The compute resources where actions are executed (e.g., BigQuery,
  Dataproc, Dataproc Serverless, Local Airflow Worker).

---

## 3. Schema Reference (`orchestration_pipeline.proto`)

### 3.1. OrchestrationPipeline (Root Message)

This is the entry point for a pipeline definition.

| Field Name | Type | Required | Supported On | Validation Rules | Description |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `model_version` | `string` | **Yes** | `airflow >= 2.9` | | Version of the declarative model (e.g., `v1`). |
| `pipeline_id` | `string` | **Yes** | `airflow >= 2.9` | `regex: ^[a-zA-Z0-9_-]+$`, `min_len: 1`, `max_len: 64` | Unique identifier for the pipeline. |
| `description` | `string` | No | `airflow >= 2.9` | | Human-readable description. |
| `runner` | `PipelineRunner` | **Yes** | `airflow >= 2.9` | `disallow_zero_enum: true` | The runner engine (must be `airflow`). |
| `owner` | `string` | **Yes** | `airflow >= 2.9` | `regex: ^[a-zA-Z0-9_#-]+$`, `min_len: 1`, `max_len: 32` | Owner identifier (e.g. team name). |
| `defaults` | `Defaults` | **Yes** | `airflow` | | Default GCP settings for the pipeline (version checked on child fields). |
| `triggers` | `repeated Trigger` | No | `airflow` | | List of triggers (runs manually if empty; version checked on child fields). |
| `actions` | `repeated Action` | **Yes** | `airflow` | `min_items: 1` | The tasks that make up the pipeline (version checked on child fields). |
| `tags` | `repeated string` | No | `airflow >= 2.9` | `regex: ^[a-zA-Z0-9_-]{1,32}$` (implicit) | Tags for metadata and filtering. |
| `notifications` | `Notification` | No | `airflow >= 2.9` | | Notification settings for success or failures. |
| `parameters` | `map<string, Parameter>` | No | `airflow >= 2.9` | `map_key_regex: ^[a-zA-Z_][a-zA-Z0-9_]*$` | Runtime parameters (`string`, `number`, `boolean`, `array`) with `default`. |

### 3.2. Defaults & Execution Config

- **`Defaults`**:
  - **Supported on**: `airflow >= 2.9` (for `project_id`, `location`,
    `execution_config`, and `retry_policy`).
  - `project_id` (string, **Required**): Default GCP Project ID.
  - `location` (string, **Required**): Default GCP Region (e.g., `us-central1`).
  - `execution_config` (`ExecutionConfig`, **Required**): Execution-related
    defaults.
  - `retry_policy` (`RetryPolicy`, optional): Pipeline-level default retry
    policy (see Section 3.5).
- **`ExecutionConfig`**:
  - `retries` (int32): Number of retries for actions (must be >= 0, default is
    0).

### 3.3. Triggers

A pipeline can be triggered by external events or schedules.

- **`Trigger`**: A wrapper message using `oneof` to support different trigger
  types: `ScheduleTrigger` (`schedule`) and `EventTrigger` (`event_trigger`,
  `eventTrigger` in YAML).
- **`ScheduleTrigger`**:
  - **Supported on**: `airflow >= 2.9`
  - `interval` (string, **Required**): Cron expression defining the schedule.
  - `start_time` (string, **Required**): Naive ISO 8601 timestamp without a
    timezone suffix or offset (e.g., `2026-01-01T00:00:00`); use `timezone` to
    specify the timezone.
  - `end_time` (string): Naive ISO 8601 timestamp without a timezone suffix or
    offset (e.g., `2026-12-31T23:59:59`); use `timezone` to specify the
    timezone.
  - `catchup` (bool): If true, backfills missed runs. Default is `false`.
  - `timezone` (string): IANA Timezone (e.g., `America/New_York`). Defaults to
    `UTC`.
- **`EventTrigger`**: Starts the pipeline when an event arrives. Pub/Sub is
  currently the only supported event source.
  - **Supported on**: `airflow >= 3.0`
  - `events` (`repeated Event`, **Required**): Events that start the pipeline.
    Exactly one event is supported.
  - `parameters` (`map<string, string>`): Maps a pipeline parameter name to a
    `${ ... }` CEL expression evaluated against the triggering event (see
    Section 7.3). Each key must be declared under the top-level `parameters`
    and match `^[a-zA-Z_][a-zA-Z0-9_]{0,63}$`.
  - An `EventTrigger` must be the only trigger of the pipeline: combining it
    with a `ScheduleTrigger` or with another `EventTrigger` is not yet
    supported.
- **`Event`**:
  - `name` (string, **Required**): Name used to reference the event in CEL
    (`events.<name>`). Must match `^[a-zA-Z_][a-zA-Z0-9_]{0,63}$`.
  - `source` (`EventSource`, **Required**, `oneof`):
    - `pubsub` (`PubSubTrigger`): Pulls messages from a Pub/Sub subscription.
- **`PubSubTrigger`**:
  - `subscription` (string, **Required**): Name of the Pub/Sub subscription
    (not the full resource path).
  - `project_id` (string): Project of the subscription. Defaults to
    `defaults.project_id`. Triggers do not resolve `${ ... }` expressions: when
    `defaults.project_id` is an expression, set `project_id` here to a literal
    value, otherwise validation fails.
  - `max_messages` (int32): Maximum number of messages pulled at once (must be
    >= 0; `0` or unset means `1`). With a value greater than `1`, only the last
    message of each pull is exposed to the pipeline; the others are
    acknowledged and not processed.
  - `poke_interval` (string): Time between two pulls, as a duration greater
    than zero (e.g., `30s`, `PT1M`). Defaults to `10s`.
  - `impersonation_chain` (`repeated string`): Service accounts to impersonate
    when pulling.
  - Messages are pulled with the `google_cloud_default` Airflow connection.
    Each message is acknowledged as soon as it is pulled, before the pipeline
    runs, which removes it from the subscription: a failed run does not make
    Pub/Sub redeliver the message. This cannot be changed.
  - **Prerequisites**:
    - The subscription must already exist and be a pull subscription; it is
      not created automatically.
    - The service account that pulls (the one of the `google_cloud_default`
      connection, or the impersonated one) needs `roles/pubsub.subscriber` on
      the subscription. With `impersonation_chain`, the impersonating account
      also needs `roles/iam.serviceAccountTokenCreator` on the impersonated
      one.
    - At least one Airflow triggerer must be running: it is the component
      that pulls the messages.

### 3.4. Notifications

Configuration for pipeline notifications on failure.

- **`Notification`**:
  - `on_pipeline_failure` (`OnPipelineFailure`): Settings for failure
    notifications.
  - `on_pipeline_success` (`OnPipelineSuccess`): Settings for success
    notifications.
- **`OnPipelineFailure`**:
  - `email` (`repeated string`): List of email addresses to notify.
- **`OnPipelineSuccess`**:
  - `email` (`repeated string`): List of email addresses to notify.
- **Examples**:
  - [pipeline-email-notification.yml](../examples/pipeline-email-notification.yml)

### 3.5. Retry Policy

Pipelines and actions support automated retries for transient failures. A retry
policy can be defined globally in `defaults.retryPolicy` or per action in
`action.retryPolicy`. An action-level policy overrides the global default. All
retry policy fields are static only (not parameterizable via `${ ... }`).

- **`RetryPolicy`**:
  - `max_retries` (int32, **Required**): Maximum number of retry attempts
    (must be >= 0).
  - Strategy (`oneof`):
    - `fixed_delay` (`FixedDelayStrategy`): Retries with a constant delay.
    - `exponential_backoff` (`ExponentialBackoffStrategy`): Retries with an
      increasing exponential delay.
- **`FixedDelayStrategy`**:
  - `retry_delay` (string, **Required**): Delay between retries (e.g., `"30s"`,
    `"2m"`).
- **`ExponentialBackoffStrategy`**:
  - `initial_delay` (string, **Required**): Initial delay for the first retry
    (e.g., `"10s"`).
  - `max_delay` (string): Maximum upper bound for the delay (e.g., `"10m"`).
  - `multiplier` (double, optional, supported on `airflow >= 3.3`): Exponential
    scaling factor (Default: `2.0`).
    *Note: Setting `multiplier` to any explicit value (including `2.0` or `0.0`)
    requires Airflow 3.3+ for compatibility checks (omit the field on earlier
    versions). At runtime, Airflow 2.x and 3.0–3.2 ignore custom multipliers and
    fall back to Airflow's built-in exponential backoff (`2.0`).*
  - `randomize_jitter` (bool, optional, supported on `airflow >= 3.3`): Whether
    to introduce random jitter (Default: `false`).
    *Note: Setting `randomize_jitter` to any explicit value (including `false`)
    requires Airflow 3.3+ for compatibility checks (omit the field on earlier
    versions). At runtime, Airflow 2.x and 3.0–3.2 ignore custom jitter settings
    and always use Airflow's built-in hash-based jitter.*

---

## 4. Actions Reference

Actions are the building blocks of the pipeline. Every action has a `name`
(unique within the pipeline), optional `depends_on` list (for ordering),
optional `run_if` CEL boolean condition (skips the task when `false`), and an
`execution_timeout` (ISO 8601 duration).

All actions support a `trigger_rule` (enum `TriggerRule`, defaults to
`all_success`):

- `all_success`: All direct parent tasks must have succeeded.
- `all_failed`: All direct parent tasks must be in a failed state.
- `all_done`: All direct parent tasks are done (regardless of success/failure).
- `one_failed`: At least one parent task has failed.
- `one_success`: At least one parent task has succeeded.
- `always`: The task runs regardless of parent states.

### 4.1. PythonAction

Runs a Python function on the local Airflow worker.

- **Supported on**: `airflow >= 2.9`
- **Engine**: `local` (`LocalEngine`, supported on `airflow >= 2.9`) - runs in
  the Airflow worker environment.
- **Key Fields**:
  - `main_file_path` (string, **Required**): Path to the Python file.
  - `python_callable` (string, **Required**): Name of the function to execute.
  - `op_kwargs` (`google.protobuf.Struct`): Keyword arguments to pass to the
    function.
  - `environment` (`PythonEnvironment`): Virtualenv requirements.
    - Can be `inline` (list of pip packages) or `path` to a `requirements.txt`.
    - `system_site_packages` (bool): Allow access to system packages. Default is
      `false`.
- **Examples**:
  - [pipeline-python-script.yml](../examples/pipeline-python-script.yml)
  - [pipeline-python-script-with-pypi-dependencies.yml](../examples/pipeline-python-script-with-pypi-dependencies.yml)

### 4.2. PysparkAction

Runs a PySpark script on Dataproc.

- **Supported on**: `airflow >= 2.9`
- **Engine**: `PysparkEngine` (**Required**, `oneof`):
  - `dataproc_on_gce` (supported on `airflow >= 2.9`): Existing or ephemeral
    Dataproc GCE Cluster.
  - `dataproc_serverless` (supported on `airflow >= 2.9`): Dataproc Serverless
    Batch.
- **Key Fields**:
  - `main_file_path` (string, **Required**): Path to the main `.py` script.
  - `archive_uris` (`repeated string`): Tarballs/zips to unpack in the executor.
  - `staging_bucket` (string): GCS bucket for staging files.
  - `py_files` (`repeated string`): Additional Python files to put on
    PYTHONPATH.
  - `environment` (`PysparkEnvironment`): Environment requirements.
    - Can be `inline` (list of pip packages) or `path` to a `requirements.txt`.
  - `params` (`map<string, string>`): Parameters passed to the PySpark job.
  - `labels` (`map<string, string>`): Labels to apply to the PySpark job.
- **Examples**:
  - [pipeline-dataproc-create-batch-pyspark.yml (Serverless)](../examples/pipeline-dataproc-create-batch-pyspark.yml)
  - [pipeline-dataproc-existing-cluster-script.yml (GCE Existing Basic)](../examples/pipeline-dataproc-existing-cluster-script.yml)
  - [pipeline-dataproc-existing-cluster-script-pyfiles.yml (GCE Existing with pyFiles)](../examples/pipeline-dataproc-existing-cluster-script-pyfiles.yml)

### 4.3. NotebookAction

Executes a Jupyter Notebook (`.ipynb`) on Dataproc.

- **Supported on**: `airflow >= 2.9`
- **Engine**: `NotebookEngine` (**Required**, `oneof`):
  - `dataproc_on_gce` (supported on `airflow >= 2.9`): Existing or ephemeral
    Dataproc GCE Cluster.
  - `dataproc_serverless` (supported on `airflow >= 2.9`): Dataproc Serverless
    Batch.
- **Key Fields**:
  - `main_file_path` (string, **Required**): Path to the `.ipynb` file.
  - `archive_uris` (`repeated string`): Resources to unpack.
  - `staging_bucket` (string): GCS bucket for staging.
  - `environment` (`NotebookEnvironment`): Environment requirements.
    - Can be `inline` (list of pip packages) or `path` to a `requirements.txt`.
  - `params` (`map<string, string>`): Parameters passed to the Notebook.
  - `labels` (`map<string, string>`): Labels to apply to the Notebook.
  - `py_files` (`repeated string`): Additional Python files to put on
    PYTHONPATH.
  - `output_uri_prefix` (string, optional): GCS URI prefix (`gs://...`) for
    archiving executed `.ipynb` files (defaults to
    `gs://<GCS_BUCKET>/composer_orchestration_pipelines_resources/`).
- **Examples**:
  - [pipeline-dataproc-create-batch.yml (Serverless)](../examples/pipeline-dataproc-create-batch.yml)

### 4.4. SqlAction

Executes SQL queries on BigQuery or Spark.

- **Supported on**: `airflow >= 2.9`
- **Engine**: `SqlEngine` (**Required**, `oneof`):
  - `bigquery` (supported on `airflow >= 2.9`): Runs on BigQuery.
  - `dataproc_serverless` (supported on `airflow >= 2.9`): Runs on Spark SQL
    (Serverless).
  - `dataproc_on_gce` (supported on `airflow >= 2.9`): Runs on Spark SQL (GCE
    Cluster).
- **Key Fields**:
  - `query` (`Query`, **Required**, `oneof`):
    - `inline`: The SQL query string directly in YAML.
    - `path`: Path to a `.sql` file.
  - `params` (`map<string, string>`): Parameters passed to the SQL job:
    - **BigQuery (`bigquery`)**: Interpolates `${param}` placeholders in SQL
      text (e.g., `FROM`/`JOIN` table or dataset identifiers) on the worker
      during `pre_execute()` after Airflow Jinja rendering, and binds all
      entries as `@param` BigQuery `STRING` query parameters (use
      `CAST(@param AS ...)` for non-string comparisons). `{{ ... }}` stays
      reserved for Airflow Jinja macros (e.g., `{{ ds }}`).
    - **Dataproc (`dataproc_serverless` / `dataproc_on_gce`)**: Passed via
      `query_variables` / `script_variables` and substituted using `${param}`
      for both `WHERE` value filters and SQL identifiers (`@param` does not
      apply).
  - `labels` (`map<string, string>`): Labels to apply to the SQL job.
- **Examples**:
  - [pipeline-sql-on-bigquery.yml (BigQuery)](../examples/pipeline-sql-on-bigquery.yml)
  - [pipeline-sql-on-dataproc-serverless.yml (Spark SQL Serverless)](../examples/pipeline-sql-on-dataproc-serverless.yml)
  - [pipeline-sql-on-dataproc-existing-cluster.yml (Spark SQL GCE Existing)](../examples/pipeline-sql-on-dataproc-existing-cluster.yml)
  - [pipeline-sql-on-dataproc-ephemeral-cluster.yml (Spark SQL GCE Ephemeral)](../examples/pipeline-sql-on-dataproc-ephemeral-cluster.yml)

### 4.5. PipelineAction (dbt / Dataform)

Orchestrates third-party transformation frameworks.

- **Supported on**: `airflow >= 2.9`
- **Framework**: `PipelineFramework` (**Required**, `oneof`):
  - `dbt`: Runs dbt Core.
    - `airflow_worker` (`DbtAirflowExecution`, supported on `airflow >= 2.9`):
      Executes locally on the Airflow worker.
      - `project_directory_path` (string, **Required**): Path to dbt project.
      - `select_models` (`repeated string`): **[DEPRECATED]** Models to run
        (equivalent to `--select`). Use `invocations` instead.
      - `tags` (`repeated string`): **[DEPRECATED]** dbt tags to filter.
    - `isolated` (`DbtIsolatedExecution`, supported on `airflow >= 2.9`):
      Executes dbt in an isolated container (via `KubernetesPodOperator` on
      Airflow).
      - `project_directory_path` (string, **Required**): Relative path or GCS
        URI to the dbt project folder (downloaded into the container at
        startup).
      - `runtime` (`oneof`, **Required**):
        - `custom_image_uri` (string): Customer-provided container image URI
          (e.g., Artifact Registry / GCR) provisioned with `dbt-core`, database
          adapters (e.g., `dbt-bigquery`), `google-cloud-cli >= 587.0.0` (for
          GCS sync and GA Knowledge Catalog ingestion), and `openlineage-dbt` +
          `openlineage-python` (when `lineage` is enabled).
      - `resources` (`ComputeResources`, optional): Compute resource boundaries
        mapped to Kubernetes Pod requests and limits.
        - `cpu` (string, optional): Requested CPU (e.g., `"1"`, `"500m"`,
          `"2"`).
        - `memory` (string, optional): Requested memory (e.g., `"2Gi"`,
          `"1024Mi"`, `"4G"`).
    - `output_gcs_uri` (string, optional): GCS URI (`gs://...`) where dbt
      `target/` and `logs/` artifacts are uploaded after execution. Defaults
      to the Composer environment's bucket under
      `orchestration_pipelines_outputs/` when `GCS_BUCKET` is set.
    - `invocations` (`repeated DbtInvocation`, optional): Ordered sequence of
      structured dbt commands executed sequentially. Defaults to a single `run`
      invocation if omitted.
      - `command` (string, **Required**): Base dbt command (`build`, `run`,
        `test`, `snapshot`, `freshness`, `source freshness`, `seed`,
        `compile`, `deps`, `run-operation`).
      - `select` (`repeated string`, optional): Node selection (`--select`).
      - `exclude` (`repeated string`, optional): Node exclusion (`--exclude`).
      - `vars` (`map<string, string>`, optional): Variables passed via `--vars`.
      - `full_refresh` (bool, optional): Pass `--full-refresh`.
      - `fail_fast` (bool, optional): Pass `--fail-fast`.
      - `threads` (int32, optional): Number of threads (`--threads`, >= 0).
      - `target` (string, optional): Target profile name (`--target`).
      - `extra_args` (`repeated string`, optional): Additional CLI flags.
      - `macro` (string, optional): Macro name to invoke when `command` is
        `run-operation` (**Required** for `run-operation`).
      - `args` (`google.protobuf.Struct`, optional): Keyword arguments passed
        via `--args` when `command` is `run-operation`.
    - `lineage` (`DbtLineageConfig`, optional, `isolated` only): Emits
      OpenLineage events during dbt execution by running execution commands via
      the `dbt-ol` wrapper (`deps`, `compile`, and `run-operation` continue
      using plain `dbt`) and configuring OpenLineage environment variables.
      - `enabled` (bool, optional): Toggle OpenLineage emission (defaults to
        `true` when the `lineage` block is set).
      - `namespace` (string, optional): Sets `OPENLINEAGE_NAMESPACE` (defaults
        to the pipeline ID).
      - `transport_type` (string, optional): Sets
        `OPENLINEAGE__TRANSPORT__TYPE` (`http` when `url` is set, otherwise
        `gcplineage`).
      - `project_id` / `location` (string, optional): Overrides for the
        `gcplineage` transport (default to pipeline `defaults.project_id` and
        `defaults.location`).
      - `url` (string, optional): Base HTTP URL for the `http` transport
        (**Required** when `transport_type` is `http`).
      - `endpoint` (string, optional): Custom HTTP endpoint path for the `http`
        transport.
      - `config_path` (string, optional): Path to an `openlineage.yml` file
        (`OPENLINEAGE_CONFIG`), mutually exclusive with inline transport
        fields.
    - `knowledge_catalog` (`DbtKnowledgeCatalogConfig`, optional): Ingests dbt
      artifacts from `target/` into Dataplex Knowledge Catalog via the GA
      `gcloud dataplex dbt metadata-jobs create` CLI (requires
      `gcloud-cli >= 587.0.0`, no `alpha` component needed; see
      [limitations.md](limitations.md)).
      - `entry_group` (string, **Required**): Existing Dataplex entry group
        short ID. Use a dedicated entry group per dbt project because full-sync
        imports (`aspects_only: false`) delete entries not present in the
        run's artifacts.
      - `location` (string, optional): Dataplex resource location (defaults to
        pipeline `defaults.location`).
      - `project_id` (string, optional): Dataplex project ID (defaults to
        pipeline `defaults.project_id`).
      - `storage_uri` (string, optional): GCS URI prefix (`gs://...`) for
        staging `dbt_metadata.jsonl` (defaults to
        `<output_gcs_uri>/dataplex_metadata/`). See **Required IAM Permissions
        (Knowledge Catalog & OpenLineage)** below for bucket read/write and
        Dataplex role requirements.
      - `aspects_only` (bool, optional): Pass `--aspects-only` to update only
        observed metadata without creating or deleting entries.
      - `skip_bigquery_link` (bool, optional): Pass `--skip-bigquery-link` to
        skip physical BigQuery table reference links.
      - `include_entry_links` (bool, optional): Emit EntryLink records
        (defaults to `false` when `lineage` is enabled, passing
        `--no-include-entry-links`, and `true` otherwise).
      - `async_mode` (bool, optional): Pass `--async` to return once Dataplex
        accepts the job (defaults to `true`; set to `false` to wait for
        completion).
    - **Required IAM Permissions (Knowledge Catalog & OpenLineage):**
      - Grant the task execution service account
        `roles/dataplex.metadataJobOwner` along with entry-group /
        connector-type permissions (e.g., `roles/dataplex.entryGroupOwner` or
        `roles/dataplex.catalogAdmin`, or least-privilege
        `roles/dataplex.entryGroupImporter` and `roles/dataplex.entryOwner`),
        or `roles/dataplex.admin`, to create Dataplex metadata ingestion jobs.
      - Grant Cloud Storage write permissions (e.g., `roles/storage.objectAdmin`
        or `storage.objects.create`) on the `output_gcs_uri` / `storage_uri`
        bucket, and ensure the Dataplex service agent (`gcp-sa-dataplex`) has
        read access to `storage_uri`.
      - When using the `gcplineage` OpenLineage transport, grant Data Lineage
        producer permissions (`roles/datalineage.producer`).
  - `dataform`: Runs Dataform.
    - `dataform_service` (`DataformServiceExecution`, supported on
      `airflow >= 2.9`): Executes via GCP Dataform API.
      - `repository_id` (string, **Required**): Dataform repository resource
        name.
      - `project_id` / `location` (string): Optional overrides.
      - `workflow_invocation` (`google.protobuf.Struct`): Additional invocation
        configs.
    - `airflow_worker` (`DataformAirflowExecution`, supported on
      `airflow >= 2.9`): Runs Dataform CLI on Airflow worker.
      - `project_directory_path` (string, **Required**): Path to Dataform
        project.
- **Key Fields**:
  - `params` (`map<string, string>`): Parameters passed to the pipeline
    execution. Note: currently not supported when executing Dataform using
    Dataform Service.
  - `labels` (`map<string, string>`): Labels to apply. Note: currently not
    supported when executing DBT or Dataform using Dataform Service.
- **Examples**:
  - [pipeline-dbt.yml (dbt on Airflow worker)](../examples/pipeline-dbt.yml)
  - [pipeline-dbt-isolated.yml (dbt isolated / Kubernetes)](../examples/pipeline-dbt-isolated.yml)
  - [pipeline-dataform-service.yml (Dataform Service)](../examples/pipeline-dataform-service.yml)
  - [pipeline-dataform-local.yml (Dataform Local)](../examples/pipeline-dataform-local.yml)

### 4.6. DataIngestionAction

Handles data ingestion tasks. Currently supports BigQuery Data Transfer Service
(DTS).

- **Supported on**: `airflow >= 2.9`
- **Config**: `BigQueryDtsSpec` (`oneof`):
  - `transfer_config_id` (string, **Required**): Resource name of the DTS
    transfer config.
  - `requested_time_range` (`TimeRange`): Time range (`start_time` and
    `end_time` ISO 8601 timestamps) for the transfer run.
  - `requested_run_time` (string, ISO 8601 timestamp): Requested run time.
  - `runtime_params` (`google.protobuf.Struct`): **[DEPRECATED]** Parameters for
    the transfer run.
  - `impersonation_chain` (`repeated string`): Service accounts to impersonate.
  - `project_id` / `location` (string): Target project/location.
- **Examples**:
  - [pipeline-bigquery-dts.yml (BQ DTS)](../examples/pipeline-bigquery-dts.yml)

### 4.7. OrchestrationPipelineAction

Triggers another Orchestration Pipeline.

- **Supported on**: `airflow >= 2.9`
- **Key Fields**:
  - `pipeline_id` (string, **Required**): ID of the target pipeline to trigger.
  - `bundle_id` (string): Version/Bundle ID of the target pipeline. Defaults to
    current bundle.
  - `wait_for_completion` (bool): If true, this action waits until the triggered
    pipeline finishes. Default is `false`.
  - `params` (`google.protobuf.Struct`): Runtime parameters forwarded to the
    triggered pipeline as `dag_run.conf`.
- **Examples**:
  - [pipeline-trigger-another-orchestration-pipeline.yml](../examples/pipeline-trigger-another-orchestration-pipeline.yml)

### 4.8. AIAction

Handles machine learning and AI tasks. Supports model uploading and batch
inference on Vertex AI via `AgentPlatform`.

- **Supported on**: `airflow >= 2.9`
- `labels` (`map<string, string>`, optional): Custom labels for the AI action.
  For model upload, passed to the Airflow operator via the model definition; for
  batch inference, passed to the batch prediction job.
- **Provider**: `agent_platform` (`oneof provider`):
  - `project_id` / `location` (string, optional): GCP project ID and region
    override (defaults to pipeline defaults).
  - `model_upload` (`AgentPlatformModelUpload`, `oneof type`):
    - `model_name` (string, **Required**): Display name for the model in Vertex
      AI.
    - `model_artifact_uri` (string, **Required**): Cloud Storage URI where the
      model artifacts are stored (e.g. `gs://bucket/models/spark_rf_model`).
    - `serving_container_image_uri` (string, **Required**): Container image URI
      used for model serving/prediction.
    - `description` (string, optional): Description of the model.
    - `impersonation_chain` (`repeated string`, optional): Service account
      impersonation chain for the model upload.
  - `batch_inference` (`AgentPlatformBatchInference`, `oneof type`):
    - `job_display_name` (string, **Required**): Display name for the batch
      prediction job in Vertex AI.
    - `model_name` (string, **Required**): Fully-qualified Vertex AI model
      resource name or ID.
    - `instances_format` (string, optional): Format of the input instances (e.g.
      `bigquery`, `jsonl`, `csv`). Defaults to `jsonl`.
    - `predictions_format` (string, optional): Format of the prediction output
      (e.g. `bigquery`, `jsonl`, `csv`). Defaults to `jsonl`.
    - `bigquery_source` (string, optional): BigQuery table URI for input data
      (e.g. `bq://project.dataset.table`).
    - `gcs_source` (`repeated string`, optional): Cloud Storage URIs for input
      data.
    - `bigquery_destination_prefix` (string, optional): BigQuery dataset URI
      prefix for output (e.g. `bq://project.dataset`).
    - `gcs_destination_prefix` (string, optional): Cloud Storage URI prefix for
      output.
    - `impersonation_chain` (`repeated string`, optional): Service account
      impersonation chain for the batch prediction job.
  - `create_and_run_custom_job` (`AgentPlatformCreateAndRunCustomJob`,
    `oneof type`, supported on `airflow >= 2.11`):
    *Note: This action is only supported on Airflow versions compatible with
    `apache-airflow-providers-google>=22.5.0`. Check details in
    [Limitations](./limitations.md).*
    - `custom_job` (`google.protobuf.Struct`): Agent Platform [`CustomJob`](https://cloud.google.com/python/docs/reference/aiplatform/latest/google.cloud.aiplatform_v1.types.CustomJob)
      configuration (`display_name`, `job_spec`, etc.).
    - `execution_timeout` (string, optional): ISO 8601 duration string for
      maximum execution time of the custom job task.
    - `impersonation_chain` (`repeated string`, optional): Service account
      impersonation chain for the custom job.
- **Examples**:
  - [pipeline-vertex-ai-upload-model.yml](../examples/pipeline-vertex-ai-upload-model.yml)
  - [pipeline-vertex-ai-batch-inference.yml](../examples/pipeline-vertex-ai-batch-inference.yml)
  - [pipeline-vertex-ai-custom-job.yml](../examples/pipeline-vertex-ai-custom-job.yml)

### 4.9. AirflowTaskAction

Instantiates and executes an arbitrary Apache Airflow operator within the
pipeline.

- **Supported on**: `airflow >= 2.9`
- **Key Fields**:
  - `operator_class` (string, **Required**): Fully qualified Python path to the
    Airflow operator class (e.g., `airflow.operators.bash.BashOperator` on
    Airflow 2, `airflow.providers.standard.operators.bash.BashOperator` on
    Airflow 3, or `airflow.providers.http.operators.http.HttpOperator`).
    Compatibility depends on the target Airflow and provider versions installed
    in your runner environment.
  - `params` (mapping/dictionary): Operator-specific parameters passed directly
    to the operator's constructor as keyword arguments (`**kwargs`). Supports
    arbitrarily nested structures (primitives, lists, maps) to configure
    operators with complex requirements (e.g., BigQuery job configurations,
    HTTP headers/payloads).
- **Examples**:
  - [pipeline-airflow-task-action.yml](../examples/pipeline-airflow-task-action.yml)

Only operators that accept configuration purely via JSON/YAML-serializable data
structures are supported. Check details in [Limitations](./limitations.md).

---

## 5. Engines Configuration Detail

### 5.1. BigQueryEngine

Used for `SqlAction` running on BigQuery.

- `location` (string): BigQuery dataset location override.
- `destination_table` (string): Table to write results to (if applicable).
- `impersonation_chain` (`repeated string`): Service accounts to impersonate.

### 5.2. Dataproc Serverless Batch Engine

Used for PySpark, Notebook, and Spark SQL actions.

- `location` (string): Region override.
- `resource_profile` (`DataprocBatchResourceProfile`, **Required**): Defines
  compute resources.
  - Supports `inline` config (using GCP `RuntimeConfig` and `EnvironmentConfig`
    structures), `path` to config file, or `external_config_path`.
  - Supports `overrides` (deep merged onto the config).
- `impersonation_chain` (`repeated string`): Service accounts to impersonate.
- **Examples**:
  - [pipeline-dataproc-create-batch-resource-profile-gcs.yml (GCS Config Path)](../examples/pipeline-dataproc-create-batch-resource-profile-gcs.yml)
  - [pipeline-dataproc-create-batch-resource-profile-gcs-overrides.yml (GCS Config with Overrides)](../examples/pipeline-dataproc-create-batch-resource-profile-gcs-overrides.yml)
  - [pipeline-dataproc-create-batch-resource-profile-relative.yml (Relative Config Path)](../examples/pipeline-dataproc-create-batch-resource-profile-relative.yml)

### 5.3. Dataproc on GCE Engine

Used for existing or ephemeral Dataproc GCE clusters.

- `existing_cluster` (`DataprocExistingClusterConfiguration`):
  - `cluster_name` (string, **Required**).
  - `project_id` / `location` (string): Optional overrides.
  - `properties` (map\<string, string>): Dataproc properties.
  - `impersonation_chain` (`repeated string`): Service accounts to impersonate.
- `ephemeral_cluster` (`DataprocEphemeralConfiguration`):
  - `cluster_name` (string, **Required**).
  - `project_id` / `location` (string): Optional overrides.
  - `resource_profile` (`DataprocClusterResourceProfile`, **Required**):
    Ephemeral cluster configuration.
  - `properties` (map\<string, string>): Dataproc properties.
  - `impersonation_chain` (`repeated string`): Service accounts to impersonate.
- **Examples**:
  - [pipeline-dataproc-ephemeral-inline.yml (Ephemeral Inline Config)](../examples/pipeline-dataproc-ephemeral-inline.yml)
  - [pipeline-dataproc-ephemeral-gcs-resource-profile.yml (Ephemeral GCS Config Path)](../examples/pipeline-dataproc-ephemeral-gcs-resource-profile.yml)
  - [pipeline-dataproc-ephemeral-gcs-resource-profile-overrides.yml (Ephemeral GCS Config with Overrides)](../examples/pipeline-dataproc-ephemeral-gcs-resource-profile-overrides.yml)
  - [pipeline-dataproc-ephemeral-relative-resource-profile.yml (Ephemeral Relative Config Path)](../examples/pipeline-dataproc-ephemeral-relative-resource-profile.yml)

---

## 6. Validation Rules (`validation.proto`)

The framework enforces strict validation using custom Proto annotations.

- `is_required` (bool): Field must not be empty (strings/repeated) or must be
  set (messages).
- `regex` (string): String must match the regex pattern.
- `min_value` (double): Numeric value must be >= specified value.
- `min_items` (uint32): Repeated field must have at least N items.
- `disallow_zero_enum` (bool): Enum field cannot use the default `0` (undefined)
  value.
- `min_len` / `max_len` (uint32): Min/Max character length for strings.
- `is_cron_expression` (bool): String must be a valid cron schedule.
- `is_iso8601_timestamp` (bool): String must be an ISO 8601 timestamp (naive
  timestamp without `Z` or UTC offset on `ScheduleTrigger` fields).
- `is_iso8601_duration` (bool): String must be an ISO 8601 duration (e.g.,
  `PT30M`, `PT1H`) or shorthand duration (e.g., `30m`, `1h 30m`).
- `is_iana_timezone` (bool): String must be a valid IANA timezone (e.g., `UTC`).
- `map_key_regex` (string): Map key must match the regex pattern.
- `map_value_regex` (string): Map value must match the regex pattern.
- `is_parameterizable` (bool): Field accepts runtime `${ ... }` CEL expressions.
- `supported_on` (`repeated RunnerSupport`): Explicit list of runners and
  optional minimum runtime versions (`RunnerSupport.runner`,
  `RunnerSupport.min_version`; empty `min_version` supports all versions of
  that runner) where a field is supported. Top-level fields without
  `supported_on` are unsupported by default; unannotated nested fields inherit
  the allowed runners of their nearest annotated ancestor, and explicit child
  annotations can only narrow (never widen) compatibility relative to
  ancestors.
- `enum_value_supported_on` (`repeated RunnerSupport`): Explicit list of
  runners and optional minimum runtime versions (`RunnerSupport.runner`,
  `RunnerSupport.min_version`) where an enum value is supported. Inherits the
  containing field's compatibility and can only narrow it relative to
  ancestors.

---

## 7. Parameters, Cross-Task Data Sharing & Conditions

Parameterizable fields and `run_if` (`runIf` in YAML) conditions accept
[Common Expression Language (CEL)](https://github.com/google/cel-spec)
`${ ... }` expressions evaluated at runtime against three namespaces. Because
task IDs and map keys may contain hyphens or other non-identifier characters,
prefer bracket indexing (`["..."]`) over `.` for map/action lookups:

- **`parameters["<name>"]`**: Pipeline parameters declared under `parameters:`
  (`string`, `number`, `boolean`, `array` of primitives), resolved in precedence
  order: `default` < Airflow `params` < asset events < `dag_run.conf` <
  `event_trigger.parameters` (see Section 7.3).
- **`run`**: Execution metadata (`run["id"]` / `run.id`, UTC ISO 8601
  `run["trigger_time"]` / `run.trigger_time`, and `YYYY-MM-DD`
  `run["trigger_date"]` / `run.trigger_date`).
- **`outputs["<action_name>"]`**: Harvested upstream output envelope containing
  `.value` and `.metadata` (`map<string, dyn>`; requires `<action_name>` in
  `depends_on`).

A fourth namespace, `events`, is available only inside
`event_trigger.parameters` (see Section 7.3).

### 7.1. Harvested Task Output Schema (`outputs["<action_name>"]`)

| Action / Engine | `.value` (CEL Type) | `.metadata` Fields (`map<string, dyn>`) |
| :--- | :--- | :--- |
| **`python`** (`local` / virtualenv) | JSON-normalized return value of `python_callable` (`dyn`, `null` on failure) | `{}` |
| **`sql`** (`bigquery`) | First result row as `map<string, dyn>` when `.value` is referenced in CEL (`{}` if 0 rows; `null` otherwise) | `job_id` (`string \| null`), `rows_written` (`int`), `bytes_billed` (`int`) |
| **`pyspark` / `notebook` / `sql`** (`dataproc_serverless`) | JSON payload uploaded to the `gs://...` URI in `os.environ["PIPELINE_OUTPUT_URI"]` (`dyn`; `null` for `sql` or if unwritten) | `batch_id` (`string \| null`) |
| **`pyspark` / `notebook` / `sql`** (`dataproc_on_gce`) | JSON payload uploaded to the `gs://...` URI in `os.environ["PIPELINE_OUTPUT_URI"]` (`dyn`; `null` for `sql` or if unwritten) | `job_id` (`string \| null`) |
| **`pipeline`** (`dataform.dataform_service` / `dataform.airflow_worker`) | `null` | `invocation_id` (`string \| null`; `null` on `airflow_worker`), `failed_actions` (`list<string>`), `successful_actions` (`list<string>`) |
| **`pipeline`** (`dbt.airflow_worker`) | `null` | `run_id` (`string`), `failed_actions` (`list<string>`), `successful_actions` (`list<string>`) |
| **`data_ingestion`** (`bigquery_dts`) | `null` | `run_id` (`string \| null`), `run_state` (`string`), `start_time` (`string \| null`), `end_time` (`string \| null`) |
| **`orchestration_pipeline` / `ai` / `airflow_task`** | Operator XCom return value, e.g., triggered run ID (`dyn`, `null` on failure) | `{}` |

- **Dataproc `PIPELINE_OUTPUT_URI`**: For referenced `pyspark` and `notebook`
  actions, `os.environ["PIPELINE_OUTPUT_URI"]` is a `gs://...` Cloud Storage
  URI (not a local filesystem path—upload JSON via the Cloud Storage SDK rather
  than local `open()`).
- **XCom Offloading & Size Limits**: Serialized `{value, metadata}` envelopes
  >= 10 KB are automatically offloaded to
  `gs://<GCS_BUCKET>/data/task_outputs/...` when `GCS_BUCKET` is configured
  (configure a bucket lifecycle TTL rule on `data/task_outputs/` if automatic
  expiration is desired). Envelopes exceeding **1 MB** fail the task; write
  larger datasets to a table or GCS object and pass its identifier instead.

### 7.2. Conditional Execution (`run_if`)

`run_if: "${ ... }"` skips the action when the boolean CEL expression evaluates
to `false`. Downstream `trigger_rule: all_done` actions can guard against
skipped or failed upstreams with `has(outputs["<action_name>"].value)`. See
[pipeline-cross-task-data-sharing.yml](../examples/pipeline-cross-task-data-sharing.yml).

### 7.3. Event Trigger Parameters (`events["<event_name>"]`)

`event_trigger.parameters` allows setting pipeline parameters from the Pub/Sub
message that started the run. Each entry maps the name of a parameter
declared under the top-level `parameters` to a `${ ... }` CEL expression that
reads the message through the `events` namespace. Actions then use the value
as `parameters["<name>"]`.

| Field | CEL Type | Description |
| :--- | :--- | :--- |
| `events.<event_name>.data` | `string` | Message body as text. A body that is not readable UTF-8 text (for example binary data) stays base64-encoded. |
| `events.<event_name>.json` | `dyn` | Message body parsed as JSON. Present only when the body is valid JSON other than `null`. |
| `events.<event_name>.attributes` | `map<string, string>` | Message attributes (an empty map when the message has none). Read an attribute by key (`attributes.<key>` or `attributes["<key>"]`) and guard optional keys with `has(...)`. Operations on the whole map, such as `"<key>" in events.<event_name>.attributes` or `size(...)`, fail validation. |
| `events.<event_name>.message_id` | `string` | Pub/Sub message ID. |
| `events.<event_name>.publish_time` | `string` | Publish time as an RFC 3339 UTC timestamp (e.g., `2026-01-01T00:00:00Z`). |
| `events.<event_name>.ordering_key` | `string` | Ordering key (empty string if none). |

- **Scope**: `events` can only be referenced in `event_trigger.parameters`,
  and those expressions cannot reference `parameters`, `run`, or `outputs`.
  Referencing `events` anywhere else (action fields, `run_if`, `defaults`,
  notifications) fails validation; pass event data to actions through pipeline
  parameters.
- **Expression form**: Each value must be a single `${ ... }` expression and
  can only reference an event declared under `events`.
- **Optional fields**: Reading an attribute or a JSON key that the message does
  not have fails the task. Guard optional fields with `has(...)`. If the
  message body may not be JSON, guard both levels:
  `has(events.<event_name>.json) && has(events.<event_name>.json.<key>)`.
- **Types**: Attribute values are always strings; use CEL conversions such as
  `int(...)`, `double(...)` or `bool(...)` to fill a `number` or `boolean`
  parameter. A value that does not match the declared type of its parameter
  fails the task. Parameters only accept a `string`, a `number`, a `boolean`
  or an `array` of primitives: a whole JSON object
  (`events.<event_name>.json`) or a JSON `null` value fails the task, even
  when `has(...)` is `true` for that key.
- **Precedence**: When a message started the run, these values override every
  other parameter source. On other runs (for example a manual run), the
  expressions are not evaluated and the other sources apply.
- **Declaration**: Each key must be declared under the top-level `parameters`
  (see Section 3.1) with a `type` and a `default`; a key that is not declared
  there fails validation. The `default` applies when no message started the
  run and no other source sets the parameter.
- **Several messages**: A run exposes a single message. When more than one
  message is pulled at once (`max_messages` greater than 1), all of them are
  acknowledged and only the last message of the batch is exposed; the others
  are not processed. The last message of a batch is not necessarily the most
  recently published one. When several pulls start the same run, only the
  latest pull is used.
- **Examples**:
  - [pipeline-pubsub-event-trigger.yml](../examples/pipeline-pubsub-event-trigger.yml)
