# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""Unit tests for the OrchestrationPipelineBuilder."""

import unittest

import pytest
import yaml

from orchestration_pipelines_models.pipeline_v1_model.orchestration_pipeline_builder import (
    OrchestrationPipelineBuilder,
)
from orchestration_pipelines_models.pipeline_v1_model.protos.orchestration_pipeline_pb2 import (
    OrchestrationPipeline,
    PipelineRunner,
)


class TestOrchestrationPipelineBuilder(unittest.TestCase):
    """Test suite for the OrchestrationPipelineBuilder."""

    def _get_valid_pipeline_def(self, **kwargs):
        """Returns a minimal valid pipeline definition, overrideable with kwargs."""
        base = {
            "model_version": "1.0",
            "pipeline_id": "test_pipeline",
            "runner": "airflow",
            "owner": "example-owner",
            "defaults": {
                "project_id": "example-project",
                "location": "us-central1",
                "execution_config": {"retries": 1},
            },
            "actions": [
                {
                    "python": {
                        "name": "dummy_action",
                        "main_file_path": "dummy.py",
                        "python_callable": "dummy",
                        "engine": {"local": {}},
                    }
                }
            ],
        }
        base.update(kwargs)
        return base

    def test_build_sets_metadata(self):
        """Tests that basic metadata is set correctly."""
        pipeline_def = self._get_valid_pipeline_def(
            pipeline_id="test_pipeline_1",
            description="A test pipeline",
            tags=["test", "example"],
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertIsInstance(pipeline, OrchestrationPipeline)
        self.assertEqual(pipeline.model_version, "1.0")
        self.assertEqual(pipeline.pipeline_id, "test_pipeline_1")
        self.assertEqual(pipeline.description, "A test pipeline")
        self.assertEqual(pipeline.runner, PipelineRunner.airflow)
        self.assertEqual(pipeline.owner, "example-owner")
        self.assertListEqual(list(pipeline.tags), ["test", "example"])

    def test_build_sets_defaults(self):
        """Tests that defaults are set correctly."""
        pipeline_def = self._get_valid_pipeline_def(
            defaults={
                "project_id": "example-project",
                "location": "us-central1",
                "execution_config": {"retries": 1},
            }
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertTrue(pipeline.HasField("defaults"))
        self.assertEqual(pipeline.defaults.project_id, "example-project")
        self.assertEqual(pipeline.defaults.location, "us-central1")
        self.assertTrue(pipeline.defaults.HasField("execution_config"))
        self.assertEqual(pipeline.defaults.execution_config.retries, 1)

    def test_build_sets_notifications(self):
        """Tests that notifications are set correctly."""
        pipeline_def = self._get_valid_pipeline_def(
            notifications={
                "on_pipeline_failure": {
                    "email": ["user1@example.com", "user2@example.com"]
                },
                "on_pipeline_success": {
                    "email": ["user1@example.com", "user2@example.com"]
                },
            }
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertTrue(pipeline.HasField("notifications"))
        self.assertTrue(pipeline.notifications.HasField("on_pipeline_failure"))
        self.assertTrue(pipeline.notifications.HasField("on_pipeline_success"))
        self.assertListEqual(
            list(pipeline.notifications.on_pipeline_failure.email),
            ["user1@example.com", "user2@example.com"],
        )
        self.assertListEqual(
            list(pipeline.notifications.on_pipeline_success.email),
            ["user1@example.com", "user2@example.com"],
        )

    def test_build_sets_triggers(self):
        """Tests that triggers are set correctly."""
        pipeline_def = self._get_valid_pipeline_def(
            triggers=[
                {
                    "schedule": {
                        "interval": "0 4 * * *",
                        "start_time": "2025-10-01T00:00:00",
                        "end_time": "2026-10-01T00:00:00",
                        "catchup": False,
                        "timezone": "UTC",
                    }
                }
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.triggers), 1)
        trigger = pipeline.triggers[0]
        self.assertTrue(trigger.HasField("schedule"))
        schedule = trigger.schedule
        self.assertEqual(schedule.interval, "0 4 * * *")
        self.assertEqual(schedule.start_time, "2025-10-01T00:00:00")
        self.assertEqual(schedule.end_time, "2026-10-01T00:00:00")
        self.assertFalse(schedule.catchup)
        self.assertEqual(schedule.timezone, "UTC")

    def test_build_action_bq_create(self):
        """Tests BQ inline action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "sql": {
                        "name": "run_bigquery_insert_job_create",
                        "query": {
                            "inline": "CREATE TABLE IF NOT EXISTS `example-project.my_dataset.my_table` (id INT64, name STRING, timestamp TIMESTAMP );"
                        },
                        "execution_timeout": "1h 30m",
                        "engine": {
                            "bigquery": {
                                "location": "US",
                                "impersonation_chain": [
                                    "test-sa@example-project.iam.gserviceaccount.com"
                                ],
                            }
                        },
                    }
                }
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 1)
        action = pipeline.actions[0]
        self.assertTrue(action.HasField("sql"))
        sql_action = action.sql
        self.assertEqual(sql_action.name, "run_bigquery_insert_job_create")
        self.assertTrue(sql_action.query.HasField("inline"))
        self.assertEqual(
            sql_action.query.inline,
            (
                "CREATE TABLE IF NOT EXISTS `example-project.my_dataset.my_table` "
                "(id INT64, name STRING, timestamp TIMESTAMP );"
            ),
        )
        self.assertEqual(sql_action.execution_timeout, "1h 30m")
        self.assertTrue(sql_action.engine.HasField("bigquery"))
        bq_engine = sql_action.engine.bigquery
        self.assertEqual(bq_engine.location, "US")
        self.assertListEqual(
            list(bq_engine.impersonation_chain),
            ["test-sa@example-project.iam.gserviceaccount.com"],
        )

    def test_build_action_bq_select(self):
        """Tests BQ Select action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "sql": {
                        "name": "run_bigquery_insert_job_create",
                        "query": {"inline": "CREATE TABLE ..."},
                        "engine": {"bigquery": {}},
                    }
                },
                {
                    "sql": {
                        "name": "run_bigquery_insert_job_select",
                        "depends_on": ["run_bigquery_insert_job_create"],
                        "query": {
                            "inline": "SELECT COUNT(*) AS row_count FROM `example-project.my_dataset.my_table` LIMIT 1;"
                        },
                        "engine": {
                            "bigquery": {
                                "location": "US",
                                "destination_table": "example-project.my_dataset.my_table_query_results",
                                "impersonation_chain": [
                                    "test-sa@example-project.iam.gserviceaccount.com"
                                ],
                            }
                        },
                    }
                },
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 2)
        action = pipeline.actions[1]
        self.assertTrue(action.HasField("sql"))
        sql_action = action.sql
        self.assertEqual(sql_action.name, "run_bigquery_insert_job_select")
        self.assertListEqual(
            list(sql_action.depends_on), ["run_bigquery_insert_job_create"]
        )
        self.assertTrue(sql_action.query.HasField("inline"))
        self.assertEqual(
            sql_action.query.inline,
            (
                "SELECT COUNT(*) AS row_count FROM "
                "`example-project.my_dataset.my_table` LIMIT 1;"
            ),
        )
        self.assertTrue(sql_action.engine.HasField("bigquery"))
        bq_engine = sql_action.engine.bigquery
        self.assertEqual(bq_engine.location, "US")
        self.assertEqual(
            bq_engine.destination_table,
            ("example-project.my_dataset.my_table_query_results"),
        )
        self.assertListEqual(
            list(bq_engine.impersonation_chain),
            ["test-sa@example-project.iam.gserviceaccount.com"],
        )

    def test_build_action_bq_select_file(self):
        """Tests BQ Select File action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "sql": {
                        "name": "run_bigquery_insert_job_create",
                        "query": {"inline": "CREATE TABLE ..."},
                        "engine": {"bigquery": {}},
                    }
                },
                {
                    "sql": {
                        "name": "run_bigquery_insert_job_select_file",
                        "depends_on": ["run_bigquery_insert_job_create"],
                        "query": {"path": "count_rows.sql"},
                        "engine": {
                            "bigquery": {
                                "location": "US",
                                "destination_table": "example-project.my_dataset.my_table_query_results2",
                                "impersonation_chain": [
                                    "test-sa@example-project.iam.gserviceaccount.com"
                                ],
                            }
                        },
                    }
                },
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 2)
        action = pipeline.actions[1]
        self.assertTrue(action.HasField("sql"))
        sql_action = action.sql
        self.assertEqual(sql_action.name, "run_bigquery_insert_job_select_file")
        self.assertListEqual(
            list(sql_action.depends_on), ["run_bigquery_insert_job_create"]
        )
        self.assertTrue(sql_action.query.HasField("path"))
        self.assertEqual(sql_action.query.path, "count_rows.sql")
        self.assertTrue(sql_action.engine.HasField("bigquery"))
        bq_engine = sql_action.engine.bigquery
        self.assertEqual(bq_engine.location, "US")
        self.assertEqual(
            bq_engine.destination_table,
            "example-project.my_dataset.my_table_query_results2",
        )
        self.assertListEqual(
            list(bq_engine.impersonation_chain),
            ["test-sa@example-project.iam.gserviceaccount.com"],
        )

    def test_build_action_dbt(self):
        """Tests DBT action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "sql": {
                        "name": "run_bigquery_insert_job_select_file",
                        "query": {"inline": "SELECT 1"},
                        "engine": {"bigquery": {}},
                    }
                },
                {
                    "pipeline": {
                        "name": "dbt_first_script_run",
                        "depends_on": ["run_bigquery_insert_job_select_file"],
                        "execution_timeout": "30m",
                        "framework": {
                            "dbt": {
                                "airflow_worker": {
                                    "project_directory_path": "/home/airflow/gcs/dags/dbt_project",
                                    "select_models": [
                                        "model_1_stg",
                                        "model_2_vip",
                                    ],
                                    "tags": ["tag1"],
                                }
                            }
                        },
                    }
                },
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 2)
        action = pipeline.actions[1]
        self.assertTrue(action.HasField("pipeline"))
        pipeline_action = action.pipeline
        self.assertEqual(pipeline_action.name, "dbt_first_script_run")
        self.assertListEqual(
            list(pipeline_action.depends_on),
            ["run_bigquery_insert_job_select_file"],
        )
        self.assertEqual(pipeline_action.execution_timeout, "30m")
        self.assertTrue(pipeline_action.framework.HasField("dbt"))
        dbt = pipeline_action.framework.dbt
        self.assertTrue(dbt.HasField("airflow_worker"))
        airflow_worker = dbt.airflow_worker
        self.assertEqual(
            airflow_worker.project_directory_path,
            "/home/airflow/gcs/dags/dbt_project",
        )
        self.assertListEqual(
            list(airflow_worker.select_models), ["model_1_stg", "model_2_vip"]
        )
        self.assertListEqual(list(airflow_worker.tags), ["tag1"])

    def test_build_action_dbt_with_invocations(self):
        """Tests DBT action with structured invocations."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "pipeline": {
                        "name": "dbt_invocations_run",
                        "framework": {
                            "dbt": {
                                "airflow_worker": {
                                    "project_directory_path": "dbt_project",
                                },
                                "output_gcs_uri": "gs://my-bucket/dbt-outputs/",
                                "invocations": [
                                    {"command": "deps"},
                                    {"command": "source freshness"},
                                    {
                                        "command": "run-operation",
                                        "macro": "grant_select",
                                        "args": {
                                            "role": "reporter",
                                            "dry_run": False,
                                            "days": 7,
                                            "tables": ["orders", "users"],
                                        },
                                    },
                                    {"command": "seed"},
                                    {
                                        "command": "build",
                                        "select": ["tag:nightly", "my_model+"],
                                        "exclude": ["legacy_model"],
                                        "vars": {"env": "prod"},
                                        "full_refresh": True,
                                        "fail_fast": True,
                                        "threads": 4,
                                        "target": "prod",
                                        "extra_args": ["--store-failures"],
                                    },
                                ],
                            }
                        },
                    }
                }
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        dbt = pipeline.actions[0].pipeline.framework.dbt
        self.assertEqual(dbt.output_gcs_uri, "gs://my-bucket/dbt-outputs/")
        self.assertEqual(len(dbt.invocations), 5)
        self.assertEqual(dbt.invocations[0].command, "deps")
        self.assertEqual(dbt.invocations[1].command, "source freshness")
        run_op_inv = dbt.invocations[2]
        self.assertEqual(run_op_inv.command, "run-operation")
        self.assertEqual(run_op_inv.macro, "grant_select")
        self.assertEqual(run_op_inv.args["role"], "reporter")
        self.assertIs(run_op_inv.args["dry_run"], False)
        self.assertEqual(run_op_inv.args["days"], 7.0)
        self.assertEqual(list(run_op_inv.args["tables"]), ["orders", "users"])
        self.assertEqual(dbt.invocations[3].command, "seed")
        build_inv = dbt.invocations[4]
        self.assertEqual(build_inv.command, "build")
        self.assertListEqual(
            list(build_inv.select), ["tag:nightly", "my_model+"]
        )
        self.assertListEqual(list(build_inv.exclude), ["legacy_model"])
        self.assertEqual(dict(build_inv.vars), {"env": "prod"})
        self.assertTrue(build_inv.full_refresh)
        self.assertTrue(build_inv.fail_fast)
        self.assertEqual(build_inv.threads, 4)
        self.assertEqual(build_inv.target, "prod")
        self.assertListEqual(list(build_inv.extra_args), ["--store-failures"])

    def test_build_action_dbt_with_knowledge_catalog(self):
        """Tests DBT action with full and minimal knowledgeCatalog configs."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "pipeline": {
                        "name": "dbt_kc_full",
                        "framework": {
                            "dbt": {
                                "airflowWorker": {
                                    "projectDirectoryPath": "dbt_project",
                                },
                                "knowledgeCatalog": {
                                    "entryGroup": "custom-dbt-group",
                                    "location": "europe-west1",
                                    "projectId": "catalog-project",
                                    "storageUri": "gs://catalog-bucket/imports/",
                                    "aspectsOnly": True,
                                    "skipBigqueryLink": True,
                                    "includeEntryLinks": False,
                                    "asyncMode": False,
                                },
                            }
                        },
                    }
                },
                {
                    "pipeline": {
                        "name": "dbt_kc_defaults",
                        "framework": {
                            "dbt": {
                                "airflowWorker": {
                                    "projectDirectoryPath": "dbt_project",
                                },
                                "knowledgeCatalog": {
                                    "entryGroup": "default-dbt-group",
                                },
                            }
                        },
                    }
                },
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        full_dbt = pipeline.actions[0].pipeline.framework.dbt
        self.assertTrue(full_dbt.HasField("knowledge_catalog"))
        kc = full_dbt.knowledge_catalog
        self.assertEqual(kc.entry_group, "custom-dbt-group")
        self.assertEqual(kc.location, "europe-west1")
        self.assertEqual(kc.project_id, "catalog-project")
        self.assertEqual(kc.storage_uri, "gs://catalog-bucket/imports/")
        self.assertTrue(kc.aspects_only)
        self.assertTrue(kc.skip_bigquery_link)
        self.assertTrue(kc.HasField("include_entry_links"))
        self.assertFalse(kc.include_entry_links)
        self.assertTrue(kc.HasField("async_mode"))
        self.assertFalse(kc.async_mode)

        default_dbt = pipeline.actions[1].pipeline.framework.dbt
        self.assertTrue(default_dbt.HasField("knowledge_catalog"))
        default_kc = default_dbt.knowledge_catalog
        self.assertEqual(default_kc.entry_group, "default-dbt-group")
        self.assertFalse(default_kc.HasField("include_entry_links"))
        self.assertFalse(default_kc.HasField("async_mode"))

    def test_build_action_dbt_isolated_with_lineage_and_knowledge_catalog(
        self,
    ):
        """Tests DBT isolated execution action with OpenLineage and Knowledge Catalog."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "pipeline": {
                        "name": "dbt_isolated_full",
                        "framework": {
                            "dbt": {
                                "isolated": {
                                    "projectDirectoryPath": "dbt_project",
                                    "customImageUri": "us-docker.pkg.dev/proj/repo/dbt:1.0",
                                    "resources": {
                                        "cpu": "2",
                                        "memory": "4Gi",
                                    },
                                },
                                "outputGcsUri": "gs://my-bucket/outputs/",
                                "invocations": [
                                    {"command": "build", "failFast": True}
                                ],
                                "lineage": {
                                    "enabled": True,
                                    "namespace": "prod-dbt",
                                    "transportType": "gcplineage",
                                    "projectId": "lineage-proj",
                                    "location": "europe-west1",
                                },
                                "knowledgeCatalog": {
                                    "entryGroup": "prod-dbt-group",
                                },
                            }
                        },
                    }
                },
                {
                    "pipeline": {
                        "name": "dbt_isolated_http_lineage",
                        "framework": {
                            "dbt": {
                                "isolated": {
                                    "projectDirectoryPath": "dbt_project",
                                    "customImageUri": "us-docker.pkg.dev/proj/repo/dbt:1.0",
                                },
                                "lineage": {
                                    "transportType": "http",
                                    "url": "https://marquez.example.com",
                                    "endpoint": "api/v1/lineage",
                                },
                            }
                        },
                    }
                },
                {
                    "pipeline": {
                        "name": "dbt_isolated_minimal",
                        "framework": {
                            "dbt": {
                                "isolated": {
                                    "projectDirectoryPath": "dbt_project",
                                    "customImageUri": "us-docker.pkg.dev/proj/repo/dbt:1.0",
                                },
                            }
                        },
                    }
                },
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        full_dbt = pipeline.actions[0].pipeline.framework.dbt
        self.assertEqual(full_dbt.WhichOneof("execution"), "isolated")
        self.assertEqual(
            full_dbt.isolated.WhichOneof("runtime"), "custom_image_uri"
        )
        self.assertEqual(
            full_dbt.isolated.custom_image_uri,
            "us-docker.pkg.dev/proj/repo/dbt:1.0",
        )
        self.assertEqual(
            full_dbt.isolated.project_directory_path, "dbt_project"
        )
        self.assertEqual(full_dbt.isolated.resources.cpu, "2")
        self.assertEqual(full_dbt.isolated.resources.memory, "4Gi")
        self.assertTrue(full_dbt.HasField("lineage"))
        self.assertTrue(full_dbt.lineage.enabled)
        self.assertEqual(full_dbt.lineage.namespace, "prod-dbt")
        self.assertEqual(full_dbt.lineage.transport_type, "gcplineage")
        self.assertEqual(full_dbt.lineage.project_id, "lineage-proj")
        self.assertEqual(full_dbt.lineage.location, "europe-west1")
        self.assertTrue(full_dbt.HasField("knowledge_catalog"))
        self.assertEqual(
            full_dbt.knowledge_catalog.entry_group, "prod-dbt-group"
        )

        http_dbt = pipeline.actions[1].pipeline.framework.dbt
        self.assertFalse(http_dbt.isolated.HasField("resources"))
        self.assertFalse(http_dbt.lineage.HasField("enabled"))
        self.assertEqual(http_dbt.lineage.transport_type, "http")
        self.assertEqual(http_dbt.lineage.url, "https://marquez.example.com")
        self.assertEqual(http_dbt.lineage.endpoint, "api/v1/lineage")

        minimal_dbt = pipeline.actions[2].pipeline.framework.dbt
        self.assertEqual(minimal_dbt.WhichOneof("execution"), "isolated")
        self.assertFalse(minimal_dbt.isolated.HasField("resources"))
        self.assertFalse(minimal_dbt.HasField("lineage"))

    def test_build_action_dataform(self):
        """Tests Dataform action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "pipeline": {
                        "name": "run_dataform",
                        "framework": {
                            "dataform": {
                                "dataform_service": {
                                    "location": "us-central1",
                                    "project_id": "example-project",
                                    "repository_id": "example-dataform-repo",
                                    "workflow_invocation": {
                                        "workspaceId": "example-dataform-workspace",
                                        "workflowSettingsYaml": "example_workflow_settings",
                                        "path": "definitions/example.sqlx",
                                        "fileContents": "config { type: 'table' } select 1",
                                    },
                                }
                            }
                        },
                    }
                }
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 1)
        action = pipeline.actions[0]
        self.assertTrue(action.HasField("pipeline"))
        pipeline_action = action.pipeline
        self.assertEqual(pipeline_action.name, "run_dataform")
        self.assertTrue(pipeline_action.framework.HasField("dataform"))
        dataform = pipeline_action.framework.dataform
        self.assertTrue(dataform.HasField("dataform_service"))
        dataform_service = dataform.dataform_service
        self.assertEqual(dataform_service.location, "us-central1")
        self.assertEqual(dataform_service.project_id, "example-project")
        self.assertEqual(
            dataform_service.repository_id, "example-dataform-repo"
        )
        self.assertTrue(dataform_service.HasField("workflow_invocation"))
        workflow_invocation = dataform_service.workflow_invocation
        self.assertEqual(
            workflow_invocation["workspaceId"], "example-dataform-workspace"
        )
        self.assertEqual(
            workflow_invocation["workflowSettingsYaml"],
            "example_workflow_settings",
        )
        self.assertEqual(
            workflow_invocation["path"], "definitions/example.sqlx"
        )
        self.assertEqual(
            workflow_invocation["fileContents"],
            "config { type: 'table' } select 1",
        )

    def test_build_action_dataproc_ephemeral_notebook(self):
        """Tests Dataproc Ephemeral Notebook action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "notebook": {
                        "name": "run_dataproc_ephemeral_notebook",
                        "main_file_path": "gs://example-bucket/data/trivialNotebook.ipynb",
                        "engine": {
                            "dataproc_on_gce": {
                                "ephemeral_cluster": {
                                    "location": "us-central1",
                                    "project_id": "example-project",
                                    "cluster_name": "ephemeral-cluster-test",
                                    "resource_profile": {
                                        "inline": {
                                            "cluster_config": {
                                                "masterConfig": {
                                                    "numInstances": 1,
                                                    "machineTypeUri": "n1-standard-4",
                                                    "diskConfig": {
                                                        "bootDiskType": "pd-standard",
                                                        "bootDiskSizeGb": 1024,
                                                    },
                                                },
                                                "workerConfig": {
                                                    "numInstances": 2,
                                                    "machineTypeUri": "n1-standard-4",
                                                    "diskConfig": {
                                                        "bootDiskType": "pd-standard",
                                                        "bootDiskSizeGb": 1024,
                                                    },
                                                },
                                            }
                                        }
                                    },
                                    "impersonation_chain": [
                                        "test-sa@example-project.iam.gserviceaccount.com"
                                    ],
                                }
                            }
                        },
                    }
                }
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 1)
        action = pipeline.actions[0]
        self.assertTrue(action.HasField("notebook"))
        notebook_action = action.notebook
        self.assertEqual(
            notebook_action.name, "run_dataproc_ephemeral_notebook"
        )
        self.assertEqual(
            notebook_action.main_file_path,
            "gs://example-bucket/data/trivialNotebook.ipynb",
        )
        self.assertTrue(notebook_action.engine.HasField("dataproc_on_gce"))
        dataproc_on_gce = notebook_action.engine.dataproc_on_gce
        self.assertTrue(dataproc_on_gce.HasField("ephemeral_cluster"))
        ephemeral_cluster = dataproc_on_gce.ephemeral_cluster
        self.assertEqual(ephemeral_cluster.location, "us-central1")
        self.assertEqual(ephemeral_cluster.project_id, "example-project")
        self.assertEqual(
            ephemeral_cluster.cluster_name, "ephemeral-cluster-test"
        )
        self.assertTrue(ephemeral_cluster.resource_profile.HasField("inline"))
        inline_profile = ephemeral_cluster.resource_profile.inline
        cluster_config = inline_profile.cluster_config
        master_config = cluster_config["masterConfig"]
        self.assertEqual(master_config["numInstances"], 1)
        self.assertEqual(master_config["machineTypeUri"], "n1-standard-4")
        self.assertEqual(
            master_config["diskConfig"]["bootDiskType"], "pd-standard"
        )
        self.assertEqual(master_config["diskConfig"]["bootDiskSizeGb"], 1024)
        worker_config = cluster_config["workerConfig"]
        self.assertEqual(worker_config["numInstances"], 2)
        self.assertEqual(worker_config["machineTypeUri"], "n1-standard-4")
        self.assertEqual(
            worker_config["diskConfig"]["bootDiskType"], "pd-standard"
        )
        self.assertEqual(worker_config["diskConfig"]["bootDiskSizeGb"], 1024)
        self.assertListEqual(
            list(ephemeral_cluster.impersonation_chain),
            ["test-sa@example-project.iam.gserviceaccount.com"],
        )

    def test_build_action_dataproc_serverless_notebook(self):
        """Tests Dataproc Serverless Notebook action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "notebook": {
                        "name": "run_dataproc_ephemeral_notebook",
                        "main_file_path": "gs://example-bucket/notebook.ipynb",
                        "engine": {
                            "dataproc_serverless": {
                                "resource_profile": {
                                    "path": "dataproc_config.yml"
                                }
                            }
                        },
                    }
                },
                {
                    "notebook": {
                        "name": "run-notebook-on-dataproc-serverless",
                        "depends_on": ["run_dataproc_ephemeral_notebook"],
                        "execution_timeout": "45m",
                        "main_file_path": "gs://example-bucket/notebookWithArchivesCheck.ipynb",
                        "staging_bucket": "example-bucket",
                        "outputUriPrefix": "gs://custom-bucket/notebooks/outputs/",
                        "archive_uris": [
                            "gs://example-bucket/custom_venv.tar.gz"
                        ],
                        "engine": {
                            "dataproc_serverless": {
                                "location": "us-central1",
                                "resource_profile": {
                                    "inline": {
                                        "environment_config": {
                                            "executionConfig": {
                                                "serviceAccount": "service-account@example-project.iam.gserviceaccount.com",
                                                "networkUri": "projects/example-project/global/networks/default",
                                                "subnetworkUri": "projects/example-project/regions/us-central1/subnetworks/default",
                                            }
                                        },
                                        "runtime_config": {
                                            "version": "2.3",
                                            "properties": {
                                                "spark.app.name": "run-notebook-on-dataproc-serverless",
                                                "spark.executor.instances": "2",
                                                "spark.driver.cores": "4",
                                            },
                                        },
                                    }
                                },
                                "impersonation_chain": [
                                    "test-sa@example-project.iam.gserviceaccount.com"
                                ],
                            }
                        },
                    }
                },
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 2)
        action = pipeline.actions[1]
        self.assertTrue(action.HasField("notebook"))
        notebook_action = action.notebook
        self.assertEqual(
            notebook_action.name, "run-notebook-on-dataproc-serverless"
        )
        self.assertListEqual(
            list(notebook_action.depends_on),
            ["run_dataproc_ephemeral_notebook"],
        )
        self.assertEqual(notebook_action.execution_timeout, "45m")
        self.assertEqual(
            notebook_action.main_file_path,
            ("gs://example-bucket/notebookWithArchivesCheck.ipynb"),
        )
        self.assertEqual(notebook_action.staging_bucket, "example-bucket")
        self.assertEqual(
            notebook_action.output_uri_prefix,
            "gs://custom-bucket/notebooks/outputs/",
        )
        self.assertListEqual(
            list(notebook_action.archive_uris),
            ["gs://example-bucket/custom_venv.tar.gz"],
        )
        self.assertTrue(notebook_action.engine.HasField("dataproc_serverless"))
        serverless = notebook_action.engine.dataproc_serverless
        self.assertEqual(serverless.location, "us-central1")
        self.assertTrue(serverless.resource_profile.HasField("inline"))
        inline_profile = serverless.resource_profile.inline
        environment_config = inline_profile.environment_config
        execution_config = environment_config["executionConfig"]
        self.assertEqual(
            execution_config["serviceAccount"],
            "service-account@example-project.iam.gserviceaccount.com",
        )
        self.assertEqual(
            execution_config["networkUri"],
            "projects/example-project/global/networks/default",
        )
        self.assertEqual(
            execution_config["subnetworkUri"],
            (
                "projects/example-project/regions/us-central1/subnetworks/default"
            ),
        )
        runtime_config = inline_profile.runtime_config
        self.assertEqual(runtime_config["version"], "2.3")
        self.assertEqual(
            runtime_config["properties"]["spark.app.name"],
            ("run-notebook-on-dataproc-serverless"),
        )
        self.assertEqual(
            runtime_config["properties"]["spark.executor.instances"], "2"
        )
        self.assertEqual(
            runtime_config["properties"]["spark.driver.cores"], "4"
        )
        self.assertListEqual(
            list(serverless.impersonation_chain),
            ["test-sa@example-project.iam.gserviceaccount.com"],
        )

    def test_build_action_dataproc_existing_cluster_notebook(self):
        """Tests Dataproc Existing Cluster Notebook action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "notebook": {
                        "name": "run-notebook-on-existing-cluster",
                        "main_file_path": "gs://example-bucket/data/trivialNotebook.ipynb",
                        "engine": {
                            "dataproc_on_gce": {
                                "existing_cluster": {
                                    "cluster_name": "test-cluster",
                                    "impersonation_chain": [
                                        "test-sa@example-project.iam.gserviceaccount.com"
                                    ],
                                }
                            }
                        },
                    }
                }
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 1)
        action = pipeline.actions[0]
        self.assertTrue(action.HasField("notebook"))
        notebook_action = action.notebook
        self.assertEqual(
            notebook_action.name, "run-notebook-on-existing-cluster"
        )
        self.assertEqual(
            notebook_action.main_file_path,
            "gs://example-bucket/data/trivialNotebook.ipynb",
        )
        self.assertTrue(notebook_action.engine.HasField("dataproc_on_gce"))
        dataproc_on_gce = notebook_action.engine.dataproc_on_gce
        self.assertTrue(dataproc_on_gce.HasField("existing_cluster"))
        existing_cluster = dataproc_on_gce.existing_cluster
        self.assertEqual(existing_cluster.cluster_name, "test-cluster")
        self.assertListEqual(
            list(existing_cluster.impersonation_chain),
            ["test-sa@example-project.iam.gserviceaccount.com"],
        )

    def test_build_action_dataproc_serverless_pyspark_gcs(self):
        """Tests Dataproc Serverless PySpark (GCS) action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "pyspark": {
                        "name": "run-pyspark-on-dataproc-serverless-gcs",
                        "main_file_path": "gs://example-bucket/data/my_spark_job.py",
                        "engine": {
                            "dataproc_serverless": {
                                "location": "us-central1",
                                "resource_profile": {
                                    "path": "dataproc_config.yml"
                                },
                                "impersonation_chain": [
                                    "test-sa@example-project.iam.gserviceaccount.com"
                                ],
                            }
                        },
                    }
                }
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 1)
        action = pipeline.actions[0]
        self.assertTrue(action.HasField("pyspark"))
        pyspark_action = action.pyspark
        self.assertEqual(
            pyspark_action.name,
            "run-pyspark-on-dataproc-serverless-gcs",
        )
        self.assertEqual(
            pyspark_action.main_file_path,
            "gs://example-bucket/data/my_spark_job.py",
        )
        self.assertTrue(pyspark_action.engine.HasField("dataproc_serverless"))
        serverless = pyspark_action.engine.dataproc_serverless
        self.assertEqual(serverless.location, "us-central1")
        self.assertTrue(serverless.resource_profile.HasField("path"))
        self.assertEqual(
            serverless.resource_profile.path, "dataproc_config.yml"
        )
        self.assertListEqual(
            list(serverless.impersonation_chain),
            ["test-sa@example-project.iam.gserviceaccount.com"],
        )

    def test_build_action_dataproc_serverless_pyspark_inline(self):
        """Tests Dataproc Serverless PySpark (Inline) action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "pyspark": {
                        "name": "run-pyspark-on-dataproc-serverless-inline",
                        "main_file_path": "gs://example-bucket/data/my_spark_job.py",
                        "engine": {
                            "dataproc_serverless": {
                                "location": "us-central1",
                                "resource_profile": {
                                    "inline": {
                                        "environment_config": {
                                            "executionConfig": {
                                                "serviceAccount": "service-account@example-project.iam.gserviceaccount.com"
                                            }
                                        },
                                        "runtime_config": {"version": "2.3"},
                                    }
                                },
                                "impersonation_chain": [
                                    "test-sa@example-project.iam.gserviceaccount.com"
                                ],
                            }
                        },
                    }
                }
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 1)
        action = pipeline.actions[0]
        self.assertTrue(action.HasField("pyspark"))
        pyspark_action = action.pyspark
        self.assertEqual(
            pyspark_action.name,
            "run-pyspark-on-dataproc-serverless-inline",
        )
        self.assertEqual(
            pyspark_action.main_file_path,
            "gs://example-bucket/data/my_spark_job.py",
        )
        self.assertTrue(pyspark_action.engine.HasField("dataproc_serverless"))
        serverless = pyspark_action.engine.dataproc_serverless
        self.assertEqual(serverless.location, "us-central1")
        self.assertTrue(serverless.resource_profile.HasField("inline"))
        inline_profile = serverless.resource_profile.inline
        self.assertEqual(
            inline_profile.environment_config["executionConfig"][
                "serviceAccount"
            ],
            "service-account@example-project.iam.gserviceaccount.com",
        )
        self.assertEqual(inline_profile.runtime_config["version"], "2.3")
        self.assertListEqual(
            list(serverless.impersonation_chain),
            ["test-sa@example-project.iam.gserviceaccount.com"],
        )

    def test_build_action_dataproc_ephemeral_pyspark(self):
        """Tests Dataproc Ephemeral PySpark action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "pyspark": {
                        "name": "run-pyspark-on-dataproc-serverless-inline",
                        "main_file_path": "gs://example-bucket/data/my_spark_job.py",
                        "engine": {
                            "dataproc_serverless": {
                                "resource_profile": {
                                    "path": "dataproc_config.yml"
                                }
                            }
                        },
                    }
                },
                {
                    "pyspark": {
                        "name": "run_dataproc_ephemeral_pyspark",
                        "depends_on": [
                            "run-pyspark-on-dataproc-serverless-inline"
                        ],
                        "main_file_path": "gs://example-bucket/data/my_spark_job.py",
                        "staging_bucket": "example-bucket",
                        "archive_uris": ["gs://example-bucket/lib.zip"],
                        "execution_timeout": "1h",
                        "engine": {
                            "dataproc_on_gce": {
                                "ephemeral_cluster": {
                                    "location": "us-central1",
                                    "project_id": "example-project",
                                    "cluster_name": "ephemeral-cluster-test",
                                    "resource_profile": {
                                        "inline": {
                                            "cluster_config": {
                                                "masterConfig": {
                                                    "numInstances": 1
                                                }
                                            }
                                        }
                                    },
                                    "impersonation_chain": [
                                        "test-sa@example-project.iam.gserviceaccount.com"
                                    ],
                                    "properties": {"foo": "bar"},
                                }
                            }
                        },
                    }
                },
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 2)
        action = pipeline.actions[1]
        self.assertTrue(action.HasField("pyspark"))
        pyspark_action = action.pyspark
        self.assertEqual(pyspark_action.name, "run_dataproc_ephemeral_pyspark")
        self.assertListEqual(
            list(pyspark_action.depends_on),
            ["run-pyspark-on-dataproc-serverless-inline"],
        )
        self.assertEqual(
            pyspark_action.main_file_path,
            "gs://example-bucket/data/my_spark_job.py",
        )
        self.assertEqual(pyspark_action.staging_bucket, "example-bucket")
        self.assertListEqual(
            list(pyspark_action.archive_uris), ["gs://example-bucket/lib.zip"]
        )
        self.assertEqual(pyspark_action.execution_timeout, "1h")
        self.assertTrue(pyspark_action.engine.HasField("dataproc_on_gce"))
        dataproc_on_gce = pyspark_action.engine.dataproc_on_gce
        self.assertTrue(dataproc_on_gce.HasField("ephemeral_cluster"))
        ephemeral_cluster = dataproc_on_gce.ephemeral_cluster
        self.assertEqual(ephemeral_cluster.location, "us-central1")
        self.assertEqual(ephemeral_cluster.project_id, "example-project")
        self.assertEqual(
            ephemeral_cluster.cluster_name, "ephemeral-cluster-test"
        )
        self.assertTrue(ephemeral_cluster.resource_profile.HasField("inline"))
        self.assertEqual(
            ephemeral_cluster.resource_profile.inline.cluster_config[
                "masterConfig"
            ]["numInstances"],
            1,
        )
        self.assertListEqual(
            list(ephemeral_cluster.impersonation_chain),
            ["test-sa@example-project.iam.gserviceaccount.com"],
        )
        self.assertEqual(ephemeral_cluster.properties["foo"], "bar")

    def test_build_action_dataproc_existing_cluster_pyspark(self):
        """Tests Dataproc Existing Cluster PySpark action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "pyspark": {
                        "name": "run-pyspark-on-existing-cluster",
                        "main_file_path": "gs://example-bucket/data/my_spark_job.py",
                        "engine": {
                            "dataproc_on_gce": {
                                "existing_cluster": {
                                    "cluster_name": "test-cluster",
                                    "impersonation_chain": [
                                        "test-sa@example-project.iam.gserviceaccount.com"
                                    ],
                                    "properties": {"propA": "valA"},
                                }
                            }
                        },
                    }
                }
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 1)
        action = pipeline.actions[0]
        self.assertTrue(action.HasField("pyspark"))
        pyspark_action = action.pyspark
        self.assertEqual(
            pyspark_action.name,
            "run-pyspark-on-existing-cluster",
        )
        self.assertEqual(
            pyspark_action.main_file_path,
            "gs://example-bucket/data/my_spark_job.py",
        )
        self.assertTrue(pyspark_action.engine.HasField("dataproc_on_gce"))
        dataproc_on_gce = pyspark_action.engine.dataproc_on_gce
        self.assertTrue(dataproc_on_gce.HasField("existing_cluster"))
        existing_cluster = dataproc_on_gce.existing_cluster
        self.assertEqual(existing_cluster.cluster_name, "test-cluster")
        self.assertListEqual(
            list(existing_cluster.impersonation_chain),
            ["test-sa@example-project.iam.gserviceaccount.com"],
        )
        self.assertEqual(existing_cluster.properties["propA"], "valA")

    def test_build_action_python_script(self):
        """Tests Python Script action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "python": {
                        "name": "python_first_script_run",
                        "execution_timeout": "10m",
                        "main_file_path": "scripts/test_script_1.py",
                        "python_callable": "main",
                        "op_kwargs": {
                            "apiEndpoint": "https://api.my-vendor.com/v1/status"
                        },
                        "engine": {"local": {}},
                    }
                }
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 1)
        action = pipeline.actions[0]
        self.assertTrue(action.HasField("python"))
        python_action = action.python
        self.assertEqual(python_action.name, "python_first_script_run")
        self.assertEqual(python_action.execution_timeout, "10m")
        self.assertEqual(
            python_action.main_file_path, "scripts/test_script_1.py"
        )
        self.assertEqual(python_action.python_callable, "main")
        self.assertEqual(
            python_action.op_kwargs["apiEndpoint"],
            "https://api.my-vendor.com/v1/status",
        )
        self.assertTrue(python_action.engine.HasField("local"))

    def test_build_action_venv_requirements_path(self):
        """Tests Venv with requirements_path action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "python": {
                        "name": "venv_first_script_run",
                        "main_file_path": "scripts/venv_test_script_1.py",
                        "python_callable": "main",
                        "environment": {
                            "requirements": {
                                "path": "scripts/requirements.txt"
                            },
                            "system_site_packages": True,
                        },
                        "engine": {"local": {}},
                    }
                }
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 1)
        action = pipeline.actions[0]
        self.assertTrue(action.HasField("python"))
        python_action = action.python
        self.assertEqual(python_action.name, "venv_first_script_run")
        self.assertEqual(
            python_action.main_file_path, "scripts/venv_test_script_1.py"
        )
        self.assertEqual(python_action.python_callable, "main")
        self.assertTrue(python_action.HasField("environment"))
        self.assertEqual(
            python_action.environment.requirements.path,
            "scripts/requirements.txt",
        )
        self.assertTrue(python_action.environment.system_site_packages)
        self.assertTrue(python_action.engine.HasField("local"))

    def test_build_action_venv_requirements_inline(self):
        """Tests Venv with list of requirements action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "python": {
                        "name": "venv_first_script_run",
                        "main_file_path": "scripts/venv_test_script_1.py",
                        "python_callable": "main",
                        "engine": {"local": {}},
                    }
                },
                {
                    "python": {
                        "name": "venv_second_script_run",
                        "depends_on": ["venv_first_script_run"],
                        "main_file_path": "scripts/venv_test_script_1.py",
                        "python_callable": "main",
                        "environment": {
                            "requirements": {
                                "inline": {"list": ["pandas>=2.0.0"]}
                            },
                            "system_site_packages": True,
                        },
                        "engine": {"local": {}},
                    }
                },
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 2)
        action = pipeline.actions[1]
        self.assertTrue(action.HasField("python"))
        python_action = action.python
        self.assertEqual(python_action.name, "venv_second_script_run")
        self.assertListEqual(
            list(python_action.depends_on), ["venv_first_script_run"]
        )
        self.assertEqual(
            python_action.main_file_path, "scripts/venv_test_script_1.py"
        )
        self.assertEqual(python_action.python_callable, "main")
        self.assertTrue(python_action.HasField("environment"))
        self.assertListEqual(
            list(python_action.environment.requirements.inline.list),
            ["pandas>=2.0.0"],
        )
        self.assertTrue(python_action.environment.system_site_packages)
        self.assertTrue(python_action.engine.HasField("local"))

    def test_build_action_sql_dataproc_serverless(self):
        """Tests SQL Dataproc Serverless action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "sql": {
                        "name": "run_sql_dataproc_serverless",
                        "query": {"inline": "SELECT 1"},
                        "engine": {
                            "dataproc_serverless": {
                                "resource_profile": {
                                    "inline": {
                                        "runtime_config": {"version": "2.3"}
                                    }
                                }
                            }
                        },
                    }
                }
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 1)
        action = pipeline.actions[0]
        self.assertTrue(action.HasField("sql"))
        sql_action = action.sql
        self.assertEqual(sql_action.name, "run_sql_dataproc_serverless")
        self.assertTrue(sql_action.query.HasField("inline"))
        self.assertEqual(sql_action.query.inline, "SELECT 1")
        self.assertTrue(sql_action.engine.HasField("dataproc_serverless"))
        serverless = sql_action.engine.dataproc_serverless
        self.assertTrue(serverless.resource_profile.HasField("inline"))
        self.assertEqual(
            serverless.resource_profile.inline.runtime_config["version"], "2.3"
        )

    def test_build_action_dataform_airflow_worker(self):
        """Tests Dataform Airflow Worker action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "pipeline": {
                        "name": "run_dataform_airflow",
                        "framework": {
                            "dataform": {
                                "airflow_worker": {
                                    "project_directory_path": "/home/airflow/gcs/dags/dataform"
                                }
                            }
                        },
                    }
                }
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 1)
        action = pipeline.actions[0]
        self.assertTrue(action.HasField("pipeline"))
        pipeline_action = action.pipeline
        self.assertEqual(pipeline_action.name, "run_dataform_airflow")
        self.assertTrue(pipeline_action.framework.HasField("dataform"))
        dataform = pipeline_action.framework.dataform
        self.assertTrue(dataform.HasField("airflow_worker"))
        self.assertEqual(
            dataform.airflow_worker.project_directory_path,
            "/home/airflow/gcs/dags/dataform",
        )

    def test_build_action_ephemeral_cluster_gcs_config(self):
        """Tests Ephemeral Cluster with GCS Config action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "pyspark": {
                        "name": "run_ephemeral_with_gcs_config",
                        "main_file_path": "gs://example-bucket/job.py",
                        "engine": {
                            "dataproc_on_gce": {
                                "ephemeral_cluster": {
                                    "location": "us-central1",
                                    "project_id": "example-project",
                                    "cluster_name": "ephemeral-gcs-test",
                                    "resource_profile": {
                                        "path": "gs://example-bucket/cluster-config.yaml"
                                    },
                                }
                            }
                        },
                    }
                }
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 1)
        action = pipeline.actions[0]
        self.assertTrue(action.HasField("pyspark"))
        pyspark_action = action.pyspark
        self.assertEqual(pyspark_action.name, "run_ephemeral_with_gcs_config")
        self.assertEqual(
            pyspark_action.main_file_path, "gs://example-bucket/job.py"
        )
        self.assertTrue(pyspark_action.engine.HasField("dataproc_on_gce"))
        dataproc_on_gce = pyspark_action.engine.dataproc_on_gce
        self.assertTrue(dataproc_on_gce.HasField("ephemeral_cluster"))
        ephemeral_cluster = dataproc_on_gce.ephemeral_cluster
        self.assertEqual(ephemeral_cluster.location, "us-central1")
        self.assertEqual(ephemeral_cluster.project_id, "example-project")
        self.assertEqual(ephemeral_cluster.cluster_name, "ephemeral-gcs-test")
        self.assertTrue(ephemeral_cluster.resource_profile.HasField("path"))
        self.assertEqual(
            ephemeral_cluster.resource_profile.path,
            "gs://example-bucket/cluster-config.yaml",
        )

    def test_build_with_pyspark_environment_requirements(self):
        """Tests that PysparkAction with environment requirements is parsed correctly."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "pyspark": {
                        "name": "run-pyspark-with-env",
                        "main_file_path": "gs://example-bucket/data/my_spark_job.py",
                        "engine": {
                            "dataproc_serverless": {
                                "location": "us-central1",
                                "resource_profile": {
                                    "path": "dataproc_config.yml"
                                },
                            }
                        },
                        "environment": {
                            "requirements": {"path": "scripts/requirements.txt"}
                        },
                    }
                }
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 1)
        action = pipeline.actions[0]
        self.assertTrue(action.HasField("pyspark"))
        pyspark_action = action.pyspark

        self.assertTrue(pyspark_action.HasField("environment"))
        self.assertTrue(pyspark_action.environment.HasField("requirements"))
        self.assertEqual(
            pyspark_action.environment.requirements.path,
            "scripts/requirements.txt",
        )

    def test_build_with_invalid_data_fails(self):
        """Tests that building with invalid data raises a ValueError."""
        invalid_pipeline_yaml_content = """
model_version: 1.0"
pipeline_id: "" # Invalid: empty required field
runner: "airflow"
owner: "valid-owner"
defaults:
  project_id: "example-project"
  location: "us-central1"
actions:
  - python:
      name: "valid-action-name"
      main_file_path: "/path/to/script.py"
      python_callable: "main"
      engine:
        local: {}
"""
        pipeline_def = yaml.safe_load(invalid_pipeline_yaml_content)

        with self.assertRaisesRegex(
            ValueError,
            (
                "Error for field 'pipeline_id': field is required and cannot be "
                "an empty string."
            ),
        ):
            OrchestrationPipelineBuilder.build(pipeline_def)

    def test_build_ai_action_vertex_upload_model(self):
        """Tests building a pipeline with an AI Vertex AI upload model action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "ai": {
                        "name": "upload_model_vertex",
                        "agent_platform": {
                            "model_upload": {
                                "model_name": "Predictor",
                                "description": "Model",
                                "model_artifact_uri": "gs://test-bucket/models/spark_rf_model",
                                "serving_container_image_uri": "us-docker.pkg.dev/vertex-ai/prediction/sklearn-cpu.1-4:latest",
                                "impersonation_chain": [
                                    "sa@custom-project.iam.gserviceaccount.com"
                                ],
                            },
                            "project_id": "custom-project",
                            "location": "us-central1",
                        },
                        "execution_timeout": "300s",
                    }
                }
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 1)
        action = pipeline.actions[0]
        self.assertTrue(action.HasField("ai"))
        ai_action = action.ai
        self.assertEqual(ai_action.name, "upload_model_vertex")
        self.assertEqual(ai_action.execution_timeout, "300s")
        self.assertTrue(ai_action.HasField("agent_platform"))
        self.assertTrue(ai_action.agent_platform.HasField("model_upload"))
        agent_platform = ai_action.agent_platform
        self.assertEqual(agent_platform.project_id, "custom-project")
        self.assertEqual(agent_platform.location, "us-central1")
        upload_model = ai_action.agent_platform.model_upload
        self.assertEqual(upload_model.model_name, "Predictor")
        self.assertEqual(upload_model.description, "Model")
        self.assertEqual(
            upload_model.model_artifact_uri,
            "gs://test-bucket/models/spark_rf_model",
        )
        self.assertEqual(
            upload_model.serving_container_image_uri,
            "us-docker.pkg.dev/vertex-ai/prediction/sklearn-cpu.1-4:latest",
        )
        self.assertEqual(
            list(upload_model.impersonation_chain),
            ["sa@custom-project.iam.gserviceaccount.com"],
        )

    def test_build_ai_action_vertex_batch_inference_success(self):
        """Tests building a pipeline with an AI Vertex AI batch inference action."""
        pipeline_def = self._get_valid_pipeline_def(
            actions=[
                {
                    "ai": {
                        "name": "batch_pred_vertex",
                        "agent_platform": {
                            "batch_inference": {
                                "job_display_name": "days_batch_pred",
                                "model_name": "projects/123/locations/us-central1/models/456",
                                "instances_format": "bigquery",
                                "predictions_format": "bigquery",
                                "bigquery_source": "bq://my-proj.mlops.test_data",
                                "bigquery_destination_prefix": "bq://my-proj.mlops",
                                "impersonation_chain": [
                                    "sa@custom-project.iam.gserviceaccount.com"
                                ],
                            },
                            "project_id": "custom-project",
                            "location": "us-central1",
                        },
                        "execution_timeout": "1200s",
                    }
                }
            ]
        )

        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

        self.assertEqual(len(pipeline.actions), 1)
        action = pipeline.actions[0]
        self.assertTrue(action.HasField("ai"))
        ai_action = action.ai
        self.assertEqual(ai_action.name, "batch_pred_vertex")
        self.assertEqual(ai_action.execution_timeout, "1200s")
        self.assertTrue(ai_action.HasField("agent_platform"))
        self.assertTrue(ai_action.agent_platform.HasField("batch_inference"))

        agent_platform = ai_action.agent_platform
        self.assertEqual(agent_platform.project_id, "custom-project")
        self.assertEqual(agent_platform.location, "us-central1")

        batch_inf = ai_action.agent_platform.batch_inference
        self.assertEqual(batch_inf.job_display_name, "days_batch_pred")
        self.assertEqual(
            batch_inf.model_name,
            "projects/123/locations/us-central1/models/456",
        )
        self.assertEqual(batch_inf.instances_format, "bigquery")
        self.assertEqual(batch_inf.predictions_format, "bigquery")
        self.assertEqual(
            batch_inf.bigquery_source, "bq://my-proj.mlops.test_data"
        )
        self.assertEqual(
            batch_inf.bigquery_destination_prefix, "bq://my-proj.mlops"
        )
        self.assertEqual(
            list(batch_inf.impersonation_chain),
            ["sa@custom-project.iam.gserviceaccount.com"],
        )


def test_build_ai_action_vertex_create_and_run_custom_job_success():
    """Tests building a pipeline with a Vertex AI create_and_run_custom_job action."""
    pipeline_def = {
        "model_version": "1.0",
        "pipeline_id": "valid_pipeline_1",
        "runner": "airflow",
        "owner": "data_eng_team",
        "defaults": {
            "project_id": "gcp-project-default",
            "location": "us-central1",
        },
        "actions": [
            {
                "ai": {
                    "name": "custom_job_vertex",
                    "agent_platform": {
                        "project_id": "custom-project",
                        "location": "us-central1",
                        "create_and_run_custom_job": {
                            "execution_timeout": "2h",
                            "impersonation_chain": [
                                "sa-1@project.iam.gserviceaccount.com"
                            ],
                            "custom_job": {
                                "displayName": "my_custom_job",
                                "jobSpec": {
                                    "workerPoolSpecs": [
                                        {
                                            "machineSpec": {
                                                "machineType": "n1-standard-4"
                                            },
                                            "replicaCount": 1,
                                        }
                                    ]
                                },
                            },
                        },
                    },
                }
            }
        ],
    }

    pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

    assert len(pipeline.actions) == 1
    ai_action = pipeline.actions[0].ai
    assert ai_action.name == "custom_job_vertex"
    assert ai_action.agent_platform.HasField("create_and_run_custom_job")
    custom_job_spec = ai_action.agent_platform.create_and_run_custom_job
    assert custom_job_spec.execution_timeout == "2h"
    assert list(custom_job_spec.impersonation_chain) == [
        "sa-1@project.iam.gserviceaccount.com"
    ]
    assert custom_job_spec.custom_job["displayName"] == "my_custom_job"


def _make_pipeline(**overrides):
    return {
        "model_version": "1.0",
        "pipeline_id": "test_pipeline",
        "runner": "airflow",
        "owner": "data_eng_team",
        "defaults": {"project_id": "proj", "location": "us-central1"},
        **overrides,
    }


def test_build_extracts_root_and_action_dynamic_bindings():
    pipeline_def = _make_pipeline(
        parameters={
            "env_project": {"type": "string", "default": "default-proj"},
            "wait_flag": {"type": "boolean", "default": True},
            "alert_emails": {"type": "array", "default": ["a@example.com"]},
        },
        defaults={
            "project_id": "${ parameters.env_project }",
            "location": "us-central1",
            "retry_policy": {
                "max_retries": 2,
                "fixed_delay": {"retry_delay": "1m"},
            },
        },
        notifications={
            "on_pipeline_failure": {"email": "${ parameters.alert_emails }"}
        },
        actions=[
            {
                "python": {
                    "name": "extract-batch",
                    "main_file_path": "scripts/extract.py",
                    "python_callable": "run",
                    "run_if": "${ parameters.wait_flag }",
                    "execution_timeout": "${ parameters.wait_flag ? '30m' : '15m' }",
                    "op_kwargs": {
                        "run_date": "${ run.trigger_date }",
                        "nested": {"project": "${ parameters.env_project }"},
                    },
                    "engine": {"local": {}},
                }
            },
            {
                "orchestration_pipeline": {
                    "name": "trigger_child",
                    "depends_on": ["extract-batch"],
                    "pipeline_id": "child_pipeline",
                    "bundle_id": "child_bundle",
                    "wait_for_completion": "${ parameters.wait_flag }",
                    "run_if": "${ has(outputs['extract-batch'].value) && outputs['extract-batch'].value.count > 0 }",
                    "params": {
                        "batch_id": "${ has(outputs.extract-batch.value) ? outputs.extract-batch.value.default : 'none' }"
                    },
                }
            },
        ],
    )

    with pytest.warns(UserWarning, match=r'outputs\["extract-batch"\]'):
        pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

    assert (
        pipeline_def["defaults"]["project_id"] == "${ parameters.env_project }"
    )
    assert dict(pipeline.dynamic_bindings) == {
        "defaults.project_id": "parameters.env_project",
        "notifications.on_pipeline_failure.email": "parameters.alert_emails",
    }
    assert pipeline.defaults.project_id == ""
    assert pipeline.defaults.retry_policy.max_retries == 2
    assert pipeline.defaults.retry_policy.fixed_delay.retry_delay == "1m"
    assert list(pipeline.notifications.on_pipeline_failure.email) == []
    assert dict(pipeline.actions[0].python.dynamic_bindings) == {
        "execution_timeout": "parameters.wait_flag ? '30m' : '15m'",
        "op_kwargs.run_date": "run.trigger_date",
        "op_kwargs.nested.project": "parameters.env_project",
    }
    child_action = pipeline.actions[1].orchestration_pipeline
    assert child_action.wait_for_completion is False
    assert (
        child_action.run_if
        == "has(outputs['extract-batch'].value) && outputs['extract-batch'].value.count > 0"
    )
    assert dict(child_action.dynamic_bindings) == {
        "wait_for_completion": "parameters.wait_flag",
        "params.batch_id": "has(outputs.extract-batch.value) ? outputs.extract-batch.value.default : 'none'",
    }


@pytest.mark.parametrize(
    ("overrides", "error_pattern"),
    [
        (
            {
                "actions": [
                    {
                        "pyspark": {
                            "name": "s",
                            "main_file_path": "gs://b/j.py",
                            "engine": {"dataproc_serverless": {}},
                            "staging_bucket": "gs://${parameters.bucket}/tmp",
                        }
                    }
                ]
            },
            r"Error for field 'actions\[0\]\.pyspark\.staging_bucket': Mid-string interpolation is not supported",
        ),
        (
            {
                "actions": [
                    {
                        "pyspark": {
                            "name": "s",
                            "main_file_path": "gs://b/j.py",
                            "engine": {
                                "dataproc_serverless": {
                                    "impersonation_chain": [
                                        "${ parameters.bucket }"
                                    ]
                                }
                            },
                        }
                    }
                ]
            },
            r"Error for field 'actions\[0\]\.pyspark\.engine\.dataproc_serverless\.impersonation_chain': individual list elements cannot be parameterized",
        ),
        (
            {
                "actions": [
                    {
                        "pyspark": {
                            "name": "s",
                            "main_file_path": "gs://b/j.py",
                            "engine": {"dataproc_serverless": {}},
                            "depends_on": ["${ parameters.bucket }"],
                        }
                    }
                ]
            },
            r"Error for field 'actions\[0\]\.pyspark\.depends_on': field is not parameterizable",
        ),
        (
            {
                "triggers": ["${ parameters.bucket }"],
                "actions": [
                    {
                        "pyspark": {
                            "name": "s",
                            "main_file_path": "gs://b/j.py",
                            "engine": {"dataproc_serverless": {}},
                        }
                    }
                ],
            },
            r"Error for field 'triggers': field is not parameterizable",
        ),
        (
            {
                "parameters": {
                    "bucket": {
                        "type": "string",
                        "default": "${ parameters.other }",
                    }
                },
                "actions": [
                    {
                        "python": {
                            "name": "s",
                            "main_file_path": "gs://b/j.py",
                            "python_callable": "run",
                            "engine": {"local": {}},
                        }
                    }
                ],
            },
            "parameter definitions cannot contain dynamic",
        ),
        (
            {
                "actions": [
                    {
                        "ai": {
                            "name": "v",
                            "agent_platform": {
                                "create_and_run_custom_job": {
                                    "custom_job": {
                                        "jobSpec": {
                                            "workerPoolSpecs": [
                                                {
                                                    "containerSpec": {
                                                        "args": [
                                                            "--a",
                                                            "${ parameters.bucket }",
                                                        ]
                                                    }
                                                }
                                            ]
                                        }
                                    }
                                }
                            },
                        }
                    }
                ]
            },
            r"Error for field 'actions\[0\]\.ai\..*\.args': individual list elements cannot be parameterized",
        ),
        (
            {
                "parameters": {"retries": {"type": "number", "default": 2}},
                "defaults": {
                    "project_id": "p",
                    "location": "us-central1",
                    "retry_policy": {"max_retries": "${ parameters.retries }"},
                },
                "actions": [
                    {
                        "python": {
                            "name": "s",
                            "main_file_path": "gs://b/j.py",
                            "python_callable": "run",
                            "engine": {"local": {}},
                        }
                    }
                ],
            },
            r"Error for field 'defaults\.retry_policy\.max_retries': field is not parameterizable",
        ),
        (
            {
                "parameters": {"retries": {"type": "number", "default": 2}},
                "actions": [
                    {
                        "python": {
                            "name": "s",
                            "main_file_path": "gs://b/j.py",
                            "python_callable": "run",
                            "retry_policy": {
                                "max_retries": "${ parameters.retries }"
                            },
                            "engine": {"local": {}},
                        }
                    }
                ],
            },
            r"Error for field 'actions\[0\]\.python\.retry_policy\.max_retries': field is not parameterizable",
        ),
        (
            {
                "parameters": {"retries": {"type": "number", "default": 2}},
                "defaults": {
                    "project_id": "p",
                    "location": "us-central1",
                    "execution_config": {"retries": "${ parameters.retries }"},
                },
                "actions": [
                    {
                        "python": {
                            "name": "s",
                            "main_file_path": "gs://b/j.py",
                            "python_callable": "run",
                            "engine": {"local": {}},
                        }
                    }
                ],
            },
            r"Error for field 'defaults\.execution_config\.retries': field is not parameterizable",
        ),
        (
            {
                "parameters": {"delay": {"type": "string", "default": "30s"}},
                "defaults": {
                    "project_id": "p",
                    "location": "us-central1",
                    "retry_policy": {
                        "max_retries": 2,
                        "fixed_delay": {"retry_delay": "${ parameters.delay }"},
                    },
                },
                "actions": [
                    {
                        "python": {
                            "name": "s",
                            "main_file_path": "gs://b/j.py",
                            "python_callable": "run",
                            "engine": {"local": {}},
                        }
                    }
                ],
            },
            r"Error for field 'defaults\.retry_policy\.fixed_delay\.retry_delay': field is not parameterizable",
        ),
        (
            {
                "parameters": {"delay": {"type": "string", "default": "10s"}},
                "actions": [
                    {
                        "python": {
                            "name": "s",
                            "main_file_path": "gs://b/j.py",
                            "python_callable": "run",
                            "retry_policy": {
                                "max_retries": 2,
                                "exponential_backoff": {
                                    "initial_delay": "${ parameters.delay }"
                                },
                            },
                            "engine": {"local": {}},
                        }
                    }
                ],
            },
            r"Error for field 'actions\[0\]\.python\.retry_policy\.exponential_backoff\.initial_delay': field is not parameterizable",
        ),
        (
            {
                "parameters": {"delay": {"type": "string", "default": "5m"}},
                "actions": [
                    {
                        "python": {
                            "name": "s",
                            "main_file_path": "gs://b/j.py",
                            "python_callable": "run",
                            "retry_policy": {
                                "max_retries": 2,
                                "exponential_backoff": {
                                    "initial_delay": "10s",
                                    "max_delay": "${ parameters.delay }",
                                },
                            },
                            "engine": {"local": {}},
                        }
                    }
                ],
            },
            r"Error for field 'actions\[0\]\.python\.retry_policy\.exponential_backoff\.max_delay': field is not parameterizable",
        ),
        (
            {
                "parameters": {"mult": {"type": "number", "default": 2}},
                "actions": [
                    {
                        "python": {
                            "name": "s",
                            "main_file_path": "gs://b/j.py",
                            "python_callable": "run",
                            "retry_policy": {
                                "max_retries": 2,
                                "exponential_backoff": {
                                    "initial_delay": "10s",
                                    "multiplier": "${ parameters.mult }",
                                },
                            },
                            "engine": {"local": {}},
                        }
                    }
                ],
            },
            r"Error for field 'actions\[0\]\.python\.retry_policy\.exponential_backoff\.multiplier': field is not parameterizable",
        ),
        (
            {
                "parameters": {"jitter": {"type": "boolean", "default": True}},
                "actions": [
                    {
                        "python": {
                            "name": "s",
                            "main_file_path": "gs://b/j.py",
                            "python_callable": "run",
                            "retry_policy": {
                                "max_retries": 2,
                                "exponential_backoff": {
                                    "initial_delay": "10s",
                                    "randomize_jitter": "${ parameters.jitter }",
                                },
                            },
                            "engine": {"local": {}},
                        }
                    }
                ],
            },
            r"Error for field 'actions\[0\]\.python\.retry_policy\.exponential_backoff\.randomize_jitter': field is not parameterizable",
        ),
        (
            {
                "parameters": {"tags": {"type": "array", "default": ["daily"]}},
                "actions": [
                    {
                        "pipeline": {
                            "name": "d",
                            "framework": {
                                "dbt": {
                                    "airflow_worker": {
                                        "project_directory_path": "dbt",
                                        "tags": "${ parameters.tags }",
                                    }
                                }
                            },
                        }
                    }
                ],
            },
            r"Error for field 'actions\[0\]\.pipeline\.framework\.dbt\.airflow_worker\.tags': field is not parameterizable",
        ),
    ],
)
def test_build_rejects_invalid_preprocessing_cases(overrides, error_pattern):
    pipeline_def = _make_pipeline(
        **{
            "parameters": {"bucket": {"type": "string", "default": "b"}},
            **overrides,
        }
    )

    with pytest.raises(ValueError, match=error_pattern):
        OrchestrationPipelineBuilder.build(pipeline_def)


def test_build_preserves_non_cel_external_variables_and_struct_list_dicts():
    custom_job = {
        "displayName": "train_job",
        "jobSpec": {
            "workerPoolSpecs": [
                {
                    "machineSpec": {
                        "machineType": "${ parameters.machine_type }"
                    },
                    "containerSpec": {
                        "imageUri": "us-docker.pkg.dev/img:latest",
                        "env": [
                            {"name": "MODEL_DIR", "value": "${AIP_MODEL_DIR}"},
                            {"name": "SUBDIR", "value": "${HOME}/out"},
                        ],
                        "args": "${ parameters.train_args }",
                    },
                }
            ]
        },
    }
    pipeline_def = _make_pipeline(
        description="Uses ${AIP_MODEL_DIR} and ${HOME}",
        parameters={
            "machine_type": {
                "type": "string",
                "default": "n1-standard-4",
                "description": "Overrides ${MACHINE_TYPE}",
            },
            "train_args": {"type": "array", "default": ["--epochs", "5"]},
        },
        actions=[
            {
                "ai": {
                    "name": "train_vertex",
                    "agent_platform": {
                        "create_and_run_custom_job": {"custom_job": custom_job}
                    },
                }
            },
            {
                "airflow_task": {
                    "name": "run_bash",
                    "operator_class": "airflow.operators.bash.BashOperator",
                    "params": {
                        "bash_command": "echo ${HOME:-/tmp} && echo ${USER}",
                        "env": {
                            "SPARK_LOG": "${spark.yarn.app.container.log.dir}"
                        },
                    },
                }
            },
        ],
    )

    pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

    ai_action = pipeline.actions[0].ai
    prefix = "agent_platform.create_and_run_custom_job.custom_job.jobSpec.workerPoolSpecs[0]"
    assert dict(ai_action.dynamic_bindings) == {
        f"{prefix}.machineSpec.machineType": "parameters.machine_type",
        f"{prefix}.containerSpec.args": "parameters.train_args",
    }
    pool0 = ai_action.agent_platform.create_and_run_custom_job.custom_job[
        "jobSpec"
    ]["workerPoolSpecs"][0]
    assert pool0["containerSpec"]["env"][0]["value"] == "${AIP_MODEL_DIR}"
    assert pool0["containerSpec"]["env"][1]["value"] == "${HOME}/out"

    bash_action = pipeline.actions[1].airflow_task
    assert dict(bash_action.dynamic_bindings) == {}
    assert (
        bash_action.params["bash_command"]
        == "echo ${HOME:-/tmp} && echo ${USER}"
    )
    assert (
        bash_action.params["env"]["SPARK_LOG"]
        == "${spark.yarn.app.container.log.dir}"
    )


def test_build_preserves_explicit_exponential_backoff_default_field_presence():
    pipeline_def = _make_pipeline(
        defaults={
            "project_id": "p",
            "location": "us-central1",
            "retry_policy": {
                "max_retries": 2,
                "exponential_backoff": {
                    "initial_delay": "10s",
                    "randomize_jitter": False,
                },
            },
        },
        actions=[
            {
                "python": {
                    "name": "s",
                    "main_file_path": "gs://b/j.py",
                    "python_callable": "run",
                    "retry_policy": {
                        "max_retries": 1,
                        "exponential_backoff": {
                            "initial_delay": "5s",
                            "multiplier": 0.0,
                        },
                    },
                    "engine": {"local": {}},
                }
            }
        ],
    )

    pipeline = OrchestrationPipelineBuilder.build(pipeline_def)
    eb = pipeline.defaults.retry_policy.exponential_backoff
    assert eb.HasField("randomize_jitter")
    assert eb.randomize_jitter is False
    assert not eb.HasField("multiplier")

    action_eb = pipeline.actions[0].python.retry_policy.exponential_backoff
    assert action_eb.HasField("multiplier")
    assert action_eb.multiplier == 0.0
    assert not action_eb.HasField("randomize_jitter")


def test_build_event_trigger_with_parameters_and_action_bindings():
    pipeline_def = _make_pipeline(
        parameters={
            "region": {"type": "string", "default": "us-central1"},
            "order_id": {"type": "number", "default": 0},
        },
        triggers=[
            {
                "eventTrigger": {
                    "events": [
                        {
                            "name": "sales_order_received",
                            "source": {
                                "pubsub": {
                                    "projectId": "my-gcp-project",
                                    "subscription": "sales-orders-sub",
                                    "maxMessages": 1,
                                    "pokeInterval": "15s",
                                    "impersonationChain": [
                                        "sa@my-gcp-project.iam.gserviceaccount.com"
                                    ],
                                }
                            },
                        }
                    ],
                    "parameters": {
                        "region": "${ events.sales_order_received.attributes.region }",
                        "order_id": "${ events.sales_order_received.json.order_id }",
                    },
                }
            }
        ],
        actions=[
            {
                "sql": {
                    "name": "aggregate_regional_sales",
                    "engine": {"bigquery": {"location": "us-central1"}},
                    "query": {
                        "inline": "CALL analytics.aggregate_region(@region, @order_id)"
                    },
                    "params": {
                        "region": "${ parameters.region }",
                        "order_id": "${ parameters.order_id }",
                    },
                }
            }
        ],
    )

    pipeline = OrchestrationPipelineBuilder.build(pipeline_def)

    assert len(pipeline.triggers) == 1
    trigger = pipeline.triggers[0]
    assert trigger.HasField("event_trigger")
    event_trigger = trigger.event_trigger
    assert len(event_trigger.events) == 1
    event = event_trigger.events[0]
    assert event.name == "sales_order_received"
    assert event.source.pubsub.project_id == "my-gcp-project"
    assert event.source.pubsub.subscription == "sales-orders-sub"
    assert event.source.pubsub.max_messages == 1
    assert event.source.pubsub.poke_interval == "15s"
    assert list(event.source.pubsub.impersonation_chain) == [
        "sa@my-gcp-project.iam.gserviceaccount.com"
    ]
    assert dict(event_trigger.parameters) == {
        "region": "${ events.sales_order_received.attributes.region }",
        "order_id": "${ events.sales_order_received.json.order_id }",
    }
    assert dict(pipeline.dynamic_bindings) == {}
    assert dict(pipeline.actions[0].sql.dynamic_bindings) == {
        "params.region": "parameters.region",
        "params.order_id": "parameters.order_id",
    }


if __name__ == "__main__":
    unittest.main()
