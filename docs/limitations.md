# Known Limitations & Constraints

This document outlines the known architectural boundaries, environment
constraints, and temporary limitations of `orchestration-pipelines`.

## 1. Compatibility

- **Airflow Compatibility:** Versions of the package 0.4.0 and older are not
  compatible with Airflow 3.2.0+.
- **Vertex AI CustomJob Action (`create_and_run_custom_job`):** Only valid with
  Airflow versions compatible with `apache-airflow-providers-google>=22.5.0`
  (requires Airflow 2.11.0+; not supported on Airflow 2.10.x).
- **Python Versions:** Supported only on Python 3.11+. Older Python runtimes
  (e.g., 3.10) are not supported.
- **dbt Knowledge Catalog Metadata Ingestion (`knowledge_catalog`):**
  Requires `gcloud-cli` (`google-cloud-cli`) version `587.0.0+` in the
  execution environment (Airflow worker or isolated container image), as
  `gcloud dataplex dbt metadata-jobs create` graduated from `alpha` to GA in
  Google Cloud SDK `587.0.0` (no `alpha` components required). On Cloud
  Composer workers, this is bundled in newer image builds (for example,
  `composer-3-airflow-2.11.1-build.23`, `composer-3-airflow-3.2.2-build.10`,
  `composer-3-airflow-3.3.1-build.6`, and `composer-2.17.17-airflow-2.11.1` or
  later); verify `gcloud --version` when targeting earlier builds. The target
  Dataplex `entry_group` must already exist in the project and location (use a
  dedicated entry group per dbt project when `aspects_only` is `false`), the
  Dataplex service agent (`gcp-sa-dataplex`) must have read access to
  `storage_uri` (especially when using the default Composer `GCS_BUCKET` or
  targeting another `project_id`), and the task service account requires
  `roles/dataplex.metadataJobOwner` along with entry-group / connector-type
  permissions (or `roles/dataplex.admin`) plus GCS write permissions on
  `storage_uri`.
- **dbt Isolated Execution (`isolated`) & OpenLineage (`lineage`):** No default
  production Google-managed dbt executor image (`managed_runtime`) is published
  yet, so `isolated.custom_image_uri` is required and must bundle `dbt-core`,
  database adapters (e.g., `dbt-bigquery`), `google-cloud-cli >= 587.0.0`, and
  (when `lineage` is enabled) `openlineage-dbt` and `openlineage-python` (with
  the `gcplineage` extra for Google Cloud Data Lineage). Workload
  `impersonation_chain` and `outputs.<action>.metadata` harvesting (`run_id`,
  `successful_actions`, `failed_actions`) are not yet supported on isolated
  execution. OpenLineage
  (`lineage`) is currently supported only with `isolated` execution, not
  `airflow_worker`.

## 2. Feature Limitations

- **Action `params` Maps:** Entries in `map<string, string>` fields (such as
  `params` on SQL, PySpark, Notebook, `dbt`, and `dataform.airflow_worker`
  actions, and `dbt.invocations[].vars`; note `dataform.dataform_service` does
  not support `params`) are passed as strings—cast values in queries or scripts
  if needed (e.g., `CAST` in BigQuery SQL). Pipeline `parameters` and
  `google.protobuf.Struct` fields (such as Python `opKwargs`,
  `orchestration_pipeline.params`, `airflow_task.params`,
  `dataform_service.workflow_invocation`, `dbt.invocations[].args`, and
  `ai.create_and_run_custom_job.custom_job`) preserve native types (`string`,
  `number`, `boolean`, `array`) when bound via `${ ... }`.
- **Dynamic CEL & Cross-Task Output Constraints:**
  - Mid-string `${ ... }` interpolation inside string literals (e.g.,
    `"prefix-${parameters.env}"`) is not supported; wrap the entire value in a
    single expression using CEL `+` concatenation
    (`"${'prefix-' + parameters['env']}"`).
  - Harvested `{value, metadata}` task output envelopes have a hard **1 MB**
    serialized size limit; pass table names or GCS URIs for larger datasets.
  - Dynamic branching (`branch`), dynamic task mapping (`forEach`), the
    `${secrets.*}` CEL namespace, and `.value` row harvesting on Dataproc Spark
    SQL actions are not currently supported.
- **YAML Keys:** Avoid using `n` or `y` (as well as `yes`, `no`, `on`, or `off`)
  as unquoted keys in your YAML definitions. Due to YAML 1.1 parsing
  specifications, these unquoted words are implicitly evaluated as boolean
  `false`/`true` rather than strings. If you must use them as strings, they must
  be wrapped in explicit quotes (e.g. `'n'` or `"y"`).
- **Event Triggers (`event_trigger`):** Require Airflow 3.0+ and are not
  supported on Airflow 2.x. Pub/Sub is currently the only event source. An
  event trigger supports a single event and must be the only trigger of the
  pipeline (combining it with a `schedule` trigger or with another event
  trigger is not yet supported). The fields of the Pub/Sub source do not accept
  `${ ... }` expressions, and messages are always pulled with the
  `google_cloud_default` connection. Messages are acknowledged as soon as they
  are pulled, so Pub/Sub does not redeliver the message of a failed run. One
  message does not always mean one run, even with `max_messages: 1`: a run
  exposes a single message through `events`. When several messages are pulled
  at once, or when several pulls happen before Airflow starts the run, all the
  messages are acknowledged and only the last one is exposed: the others are
  not processed, and the last one is not necessarily the most recently
  published.
- **Exponential Backoff Retry Strategy:** Setting `multiplier` or
  `randomize_jitter` requires Airflow 3.3+ (`BackoffRetryPolicy`). Airflow
  versions earlier than 3.3 (both Airflow 2.x and Airflow 3.0–3.2) ignore custom
  `multiplier` and `randomize_jitter` in Airflow's retry scheduler and fall back
  to built-in hash-based jitter with a fixed multiplier of 2.0.

## 3. Managed Airflow on GCP limitations

- **Lack of support of per-folder role auto registration**

## 4. AirflowTaskAction Operator Support Limitations

The current implementation of `AirflowTaskAction` instantiates operators
dynamically by unpacking the `params` field directly as keyword arguments
(`**kwargs`) into the target class constructor. Consequently, only operators
that accept configuration purely via JSON/YAML-serializable data structures are
supported.

---

### 4.1. Unsupported Operators & Current Limitations

The current engine cannot dynamically resolve custom Python objects or execute
code during DAG parsing. Therefore, the following patterns are not currently
supported:

1. **Python Callables & Callbacks**
   - Operators requiring executable Python functions or callbacks (e.g.,
     `python_callable` in `PythonOperator`, `BranchPythonOperator`, or
     `ShortCircuitOperator`) cannot be passed via YAML.
   - *Limitation:* The action cannot resolve a dotted string path (e.g.,
     `"my_module.my_func"`) into an executable Python callable.

2. **Complex SDK Objects & Data Models**
   - Operators requiring specialized client objects, typed models, or
     third-party SDK classes in their constructor parameters cannot be
     initialized directly.
   - *Examples:*
     - `KubernetesPodOperator` when configured with instantiated Kubernetes
       client models (`k8s.V1Volume`, `k8s.V1EnvVar`,
       `k8s.V1ResourceRequirements`).
     - `DockerOperator` when requiring `docker.types.Mount` objects.
     - Sensors expecting `datetime.timedelta` objects rather than numeric
       seconds or string templates.

---

### 4.2. Workarounds & Best Practices

- **Prefer REST/Job Configuration Schemas:** When working with cloud providers
  (GCP, AWS, Snowflake), use operators that accept standard dictionary configs
  (such as `BigQueryInsertJobOperator`) rather than operators requiring
  pre-built Python client objects.
- **Use Existing Dedicated Actions:** For workflows requiring custom Python
  logic, use existing specialized pipeline actions rather than attempting to
  embed arbitrary code references inside `AirflowTaskAction`.
