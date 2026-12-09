# Change Log

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased] - yyyy-mm-dd

## [1.3.0] - 2026-12-09

### Added

- Runtime parameterization with pipeline-level `parameters`, CEL-based
  `dynamic_bindings`, conditional execution (`run_if`), and cross-task output
  harvesting.
- Runner and Airflow version compatibility schema metadata (`supported_on`) and
  `RunnerCompatibilityValidator` in `orchestration_pipelines_models`.
- Structured dbt `invocations` (e.g., `build`, `run`, `test`, `deps`,
  `run-operation`) and `output_gcs_uri` syncing in `DbtFrameworkSpec`.
- Dataplex Knowledge Catalog metadata ingestion (`knowledge_catalog`) for dbt
  actions on Celery workers.
- Support for `py_files` dependencies and custom, parameterizable
  `output_uri_prefix` in `NotebookAction`.
- Configurable `ExponentialBackoffStrategy` (`multiplier` and
  `randomize_jitter`) for Airflow 3.3+.
- Support for `impersonation_chain` in `AgentPlatformModelUpload` (`AIAction`).

### Changed

- Updated minimum required Python version to 3.11+.
- Added full ISO 8601 duration support (e.g., `PT30M`, `P1D`) alongside
  shorthand durations.
- **Breaking:** Disallowed timezone suffixes (e.g., `Z`) and offsets in
  `ScheduleTrigger` `start_time`/`end_time` in favor of the `timezone` field.

### Deprecated

- `select_models` and `tags` in `DbtAirflowExecution` in favor of structured
  dbt `invocations`.

### Fixed

- Hardened BigQuery SQL execution with execution-time `SqlAction.params`
  interpolation, lexical placeholder validation, and parse/execution-time
  `destinationTable` validation.
- Added execution-time Spark SQL validation for Dataproc SQL variables
  (`query_variables` and `script_variables`).
- Enabled native Airflow exponential backoff and `max_retry_delay` for retry
  policies.
- Optimized DAG parsing with manifest read retries and normalized relative path
  resolution in `FileManager`.
- Enforced full-string regex matching in `PipelineValidator` and fixed
  repeated-field detection for Protobuf 7.x compatibility.

## [1.2.1] - 2026-10-12

### Removed

- Unused `papermill` runtime dependency (and its transitive Jupyter
  dependencies) from the package.

## [1.2.0] - 2026-10-08

### Added

- Support for `AirflowTaskAction` (`airflow_task`) to instantiate and execute
  arbitrary Apache Airflow operators within a pipeline.
- Support for creating and running Vertex AI custom jobs
  (`create_and_run_custom_job`) in `AIAction`.
- Support for `retry_policy` at both pipeline defaults and action levels with
  `fixed_delay` and `exponential_backoff` strategies.
- Support for email notifications on pipeline success (`on_pipeline_success`).
- Support for passing `data_root` in `generate()` for unversioned pipelines.

### Changed

- Updated minimum required Python version to 3.10+.

### Deprecated

- `execution_config` in pipeline `defaults` in favor of `retry_policy`.

### Fixed

- Resolved Dataproc file references (`main_file_path`, `py_files`, and
  `archive_uris`) to Cloud Storage blob URIs in Converter V1.
- Improved handling of missing pipeline definition files during DAG generation.
- Surfaced task creation errors with action context when generating tasks.
- Preserved negative signs when converting durations in `duration_to_timedelta`.

## [1.1.0] - 2026-09-02

### Added

- Support for `@once` trigger schedule interval.

### Fixed

- Output overwriting on historical runs for Dataproc notebook actions by
  properly resolving template variables.
- Schedule triggers population for unversioned pipelines.

## [1.0.0] - 2026-08-24

### Added

- Observability metrics for pipeline runs via DAG callbacks (success/failure
  counters).
- Observability metrics for action execution using a custom operator.
- Observability metrics for internal pipeline metadata population.
- The library limitations have been documented and can be found under
  `docs/limitations.md`.

### Fixed

- Dummy DAG indicating parsing errors now fails by default with an
  `AirflowFailException` showing the parsing error message.
- Actions running on Dataproc Ephemeral Cluster as engine are properly marked as
  success/failed based on the job status, abstracting the cleanup step result.

## [0.4.1] - 2026-08-18

### Added

- A separate document for known limitations and compatibility constraints
  (`docs/limitations.md`).

### Fixed

- Serialization compatibility with Airflow 3.2+.

## [0.4.0] - 2026-08-12

### Added

- Support for `.yaml` extension for pipeline definition files in addition to
  `.yml`.
- `doc_md` documentation generation for unversioned pipeline workflows.
- Source pipeline definition file path included in DAG `doc_md` metadata.
- Support for Agent Platform upload model in `AIAction`.
- Support for triggering batch inference on Agent Platform in `AIAction`.
- Emiting metrics with respect to count and duration of parsing pipeline.

### Changed

- Migrated local Dataform file staging command from `gsutil` to
  `gcloud storage`.

### Fixed

- Detection of circular dependencies between actions during pipeline validation.
- Path resolution in `FileManager` for non-versioned pipelines.
- `dag_id` verification check in `globals()`.
- PyPI documentation links in `README.md`.

## [0.3.0] - 2026-07-08

### Added

- Params support for SQL, Pyspark and Notebook actions.
- Params support for DBT pipeline and Dataform pipeline local (on Airflow)
  executions.
- Support for custom labels in Dataproc, SQL, and Dataform local execution.
- Inline requirements support for Notebook/PySpark run on Dataproc.
- Support for trigger rules in all actions.
- New action, supporting triggering another orchestration pipeline.

### Changed

- Replaced `runtime_params` from BigQuery DTS action with two specific fields:
  `requested_run_time` and `requested_time_range`.

### Fixed

- Improved error message for datetime/cron/duration/timezone validation.
- Adjusted examples to comply with validation rules.

## [0.2.0] - 2026-05-15

### Added

- Action for triggering existing BigQuery DTS configuration.

### Changed

- Performance improvements.

### Fixed

- Inline query option for SQL action with Dataproc engine selected.

## [0.1.2] - 2026-04-17

### Changed

- The Dataform local docker image has been updated. Now users should not provide
  the dataform-core version in the workflow_settings.yaml.
- Performance improvements.

### Fixed

- Auto-generated batch_id for actions using dataprocServerless is now resolved
  properly in both Airflow 2 and Airflow 3.

[0.1.2]: https://github.com/GoogleCloudPlatform/orchestration-pipelines/releases/tag/v0.1.2
[0.2.0]: https://github.com/GoogleCloudPlatform/orchestration-pipelines/compare/v0.1.2...v0.2.0
[0.3.0]: https://github.com/GoogleCloudPlatform/orchestration-pipelines/compare/v0.2.0...v0.3.0
[0.4.0]: https://github.com/GoogleCloudPlatform/orchestration-pipelines/compare/v0.3.0...v0.4.0
[0.4.1]: https://github.com/GoogleCloudPlatform/orchestration-pipelines/compare/v0.4.0...v0.4.1
[1.0.0]: https://github.com/GoogleCloudPlatform/orchestration-pipelines/compare/v0.4.1...v1.0.0
[1.1.0]: https://github.com/GoogleCloudPlatform/orchestration-pipelines/compare/v1.0.0...v1.1.0
[1.2.0]: https://github.com/GoogleCloudPlatform/orchestration-pipelines/compare/v1.1.0...v1.2.0
[1.2.1]: https://github.com/GoogleCloudPlatform/orchestration-pipelines/compare/v1.2.0...v1.2.1
[1.3.0]: https://github.com/GoogleCloudPlatform/orchestration-pipelines/compare/v1.2.1...v1.3.0
[Unreleased]: https://github.com/GoogleCloudPlatform/orchestration-pipelines/compare/v1.3.0...main
