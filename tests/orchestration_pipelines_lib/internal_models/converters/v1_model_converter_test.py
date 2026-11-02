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
"""Unit tests for the v1_model_converter module."""

import unittest
from functools import partial
from unittest.mock import MagicMock, patch

import pytest
from google.protobuf import json_format, struct_pb2

from orchestration_pipelines_lib.internal_models import (
    actions as internal_actions,
)
from orchestration_pipelines_lib.internal_models import (
    pipeline as internal_pipeline,
)
from orchestration_pipelines_lib.internal_models import (
    triggers as internal_triggers,
)
from orchestration_pipelines_lib.internal_models.converters.v1_model_converter import (
    ConverterV1ToInternal,
)
from orchestration_pipelines_lib.utils.file_manager import FileManager
from orchestration_pipelines_models.pipeline_v1_model.protos import (
    orchestration_pipeline_pb2 as v1_protos,
)


def _mock_resolve_path(prefix: str, path: str) -> str | None:
    match path:
        case str() if path.startswith("gs://"):
            return path
        case str() if path:
            return f"{prefix}{path}"
        case _:
            return None


def _create_mock_file_manager() -> MagicMock:
    file_manager = MagicMock(spec=FileManager)
    file_manager.resolve_path.side_effect = partial(
        _mock_resolve_path, "resolved/"
    )
    file_manager.resolve_to_gcs_uri.side_effect = partial(
        _mock_resolve_path, "gs://bucket/resolved/"
    )
    file_manager.get_blob_reference.side_effect = partial(
        _mock_resolve_path, "gs://bucket/"
    )
    file_manager.to_gcs_uri.side_effect = partial(
        _mock_resolve_path, "gs://bucket/"
    )
    file_manager.extract_relative_path.side_effect = lambda path: (
        path.removeprefix("resolved/") if path else None
    )
    return file_manager


class TestConverterV1ToInternal(unittest.TestCase):
    """Test suite for the v1 to internal model converter."""

    def setUp(self):
        """Set up the test case."""
        self.file_manager = _create_mock_file_manager()
        self.converter = ConverterV1ToInternal(self.file_manager)
        self.defaults = v1_protos.Defaults(
            project_id="default-project",
            location="default-location",
        )
        self.labels = {"op:orchestration_pipeline": "true"}

    @patch(
        "orchestration_pipelines_lib.internal_models.converters.v1_model_converter.v1_pipeline_protos.TriggerRule"
    )
    def test_convert_trigger_rule_unmapped_raises_value_error(
        self, mock_trigger_rule
    ):
        """Tests that an unmapped trigger rule raises a ValueError."""
        mock_trigger_rule.Name.return_value = "unsupported_rule"
        with self.assertRaisesRegex(
            ValueError, "Unsupported or unmapped trigger rule: unsupported_rule"
        ):
            self.converter._convert_trigger_rule(999)

    def test_convert_trigger_rule_mapped_success(self):
        """Tests that mapped trigger rules convert correctly."""
        self.assertEqual(
            self.converter._convert_trigger_rule(
                v1_protos.TriggerRule.all_success
            ),
            "all_success",
        )
        self.assertEqual(
            self.converter._convert_trigger_rule(v1_protos.TriggerRule.always),
            "always",
        )

    def test_convert_trigger_rule_undefined_defaults_to_all_success(self):
        """Tests that undefined trigger rule defaults to all_success."""
        self.assertEqual(
            self.converter._convert_trigger_rule(
                v1_protos.TriggerRule.trigger_rule_undefined
            ),
            "all_success",
        )

    def test_convert_to_internal_model_full(self):
        """Tests conversion of a full v1 pipeline model."""
        v1_pipeline = v1_protos.OrchestrationPipeline(
            pipeline_id="test-pipeline",
            description="A test pipeline",
            owner="test-owner",
            runner=v1_protos.PipelineRunner.airflow,
            tags=["tag1", "job:test-job"],
            defaults=v1_protos.Defaults(
                project_id="example-project",
                location="us-central1",
                execution_config=v1_protos.ExecutionConfig(retries=3),
            ),
            triggers=[
                v1_protos.Trigger(
                    schedule=v1_protos.ScheduleTrigger(
                        interval="0 0 * * *",
                        start_time="2023-01-01T00:00:00",
                        end_time="2024-01-01T00:00:00",
                        catchup=False,
                        timezone="UTC",
                    )
                )
            ],
            actions=[
                v1_protos.Action(
                    python=v1_protos.PythonAction(
                        name="python-task",
                        main_file_path="path/to/script.py",
                        python_callable="my_func",
                    )
                )
            ],
            notifications=v1_protos.Notification(
                on_pipeline_failure=v1_protos.OnPipelineFailure(
                    email=["test@example.com"]
                ),
                on_pipeline_success=v1_protos.OnPipelineSuccess(
                    email=["test@example.com"]
                ),
            ),
        )

        internal_model = self.converter.convert_to_internal_model(v1_pipeline)

        self.assertIsInstance(internal_model, internal_pipeline.PipelineModel)
        self.assertEqual(internal_model.metadata.pipelineId, "test-pipeline")
        self.assertEqual(
            internal_model.defaults.cloudDefault.project, "example-project"
        )
        self.assertEqual(internal_model.runner, "airflow")
        self.assertEqual(len(internal_model.triggers), 1)
        self.assertEqual(len(internal_model.actions), 1)
        self.assertIsNotNone(internal_model.notifications.onPipelineFailure)
        self.assertIsNotNone(internal_model.notifications.onPipelineSuccess)
        self.assertEqual(
            internal_model.actions[0].filename, "resolved/path/to/script.py"
        )

    def test_convert_notifications_on_pipeline_failure(self):
        """Tests conversion of notification settings for failed dag."""
        v1_notification = v1_protos.Notification(
            on_pipeline_failure=v1_protos.OnPipelineFailure(
                email=["test@example.com"]
            )
        )

        internal_notification = self.converter.convert_notifications(
            v1_notification
        )

        self.assertEqual(
            internal_notification.onPipelineFailure.email, ["test@example.com"]
        )

    def test_convert_notifications_on_pipeline_success(self):
        """Tests conversion of notification settings for success dag."""
        v1_notification = v1_protos.Notification(
            on_pipeline_success=v1_protos.OnPipelineSuccess(
                email=["test@example.com"]
            )
        )

        internal_notification = self.converter.convert_notifications(
            v1_notification
        )

        self.assertEqual(
            internal_notification.onPipelineSuccess.email, ["test@example.com"]
        )

    def test_convert_notifications_on_empty_input(self):
        """Tests conversion of notification on empty input."""
        v1_notification_empty = v1_protos.Notification()

        internal_notification_empty = self.converter.convert_notifications(
            v1_notification_empty
        )

        self.assertIsNone(internal_notification_empty.onPipelineSuccess)
        self.assertIsNone(internal_notification_empty.onPipelineFailure)
        self.assertIsNone(self.converter.convert_notifications(None))

    def test_convert_trigger(self):
        """Tests conversion of trigger settings."""
        v1_trigger = v1_protos.Trigger(
            schedule=v1_protos.ScheduleTrigger(
                interval="* * * * *",
                start_time="2023-01-01T00:00:00",
                end_time="2024-01-01T00:00:00",
                catchup=True,
                timezone="America/New_York",
            )
        )
        internal_trigger = self.converter.convert_trigger(v1_trigger)
        self.assertIsInstance(
            internal_trigger, internal_triggers.ScheduleTriggerModel
        )
        self.assertEqual(internal_trigger.scheduleInterval, "* * * * *")
        self.assertEqual(internal_trigger.timezone, "America/New_York")

    def test_convert_trigger_unknown_type(self):
        """Tests that an unknown trigger type raises a TypeError."""
        v1_trigger = v1_protos.Trigger()  # Empty trigger
        with self.assertRaisesRegex(TypeError, "Unknown trigger type"):
            self.converter.convert_trigger(v1_trigger)

    def test_convert_action_unknown_type(self):
        """Tests that an unknown action type raises a TypeError."""
        v1_action = v1_protos.Action()  # Empty action
        defaults = v1_protos.Defaults()
        with self.assertRaisesRegex(TypeError, "Unknown action type"):
            self.converter.convert_action(
                v1_action, defaults, shared_labels=self.labels
            )

    def test_convert_action_labels_merging(self):
        """Tests that action labels are properly merged without leaking."""
        action1 = v1_protos.Action(
            sql=v1_protos.SqlAction(
                name="sql1",
                query=v1_protos.Query(inline="SELECT 1"),
                labels={"action_specific_label": "value1"},
                engine=v1_protos.SqlEngine(
                    bigquery=v1_protos.BigQueryEngine(location="US")
                ),
            )
        )
        action2 = v1_protos.Action(
            sql=v1_protos.SqlAction(
                name="sql2",
                query=v1_protos.Query(inline="SELECT 2"),
                engine=v1_protos.SqlEngine(
                    bigquery=v1_protos.BigQueryEngine(location="US")
                ),
            )
        )

        base_labels = {"pipeline_label": "pipeline_value"}

        internal_action1 = self.converter.convert_action(
            action1, self.defaults, base_labels
        )
        internal_action2 = self.converter.convert_action(
            action2, self.defaults, base_labels
        )

        # First action should have both base labels and its own specific labels
        self.assertEqual(
            internal_action1.labels,
            {
                "pipeline_label": "pipeline_value",
                "action_specific_label": "value1",
            },
        )

        # Second action shouldn't receive the first action's specific labels (no state leak)
        self.assertEqual(
            internal_action2.labels, {"pipeline_label": "pipeline_value"}
        )

        # The base labels dict should remain unmutated
        self.assertEqual(base_labels, {"pipeline_label": "pipeline_value"})

    def test_convert_orchestration_pipeline_action(self):
        """Tests conversion of an orchestration pipeline action."""
        v1_action = v1_protos.OrchestrationPipelineAction(
            name="orchestration-task",
            pipeline_id="target-pipeline",
            execution_timeout="120s",
            depends_on=["dep1"],
            wait_for_completion=True,
            bundle_id="bundle-id",
            trigger_rule=v1_protos.TriggerRule.all_done,
        )

        internal_action = self.converter._convert_orchestration_pipeline_action(
            v1_action, self.defaults
        )

        self.assertIsInstance(
            internal_action, internal_actions.OrchestrationPipelineActionModel
        )
        self.assertEqual(internal_action.name, "orchestration-task")
        self.assertEqual(internal_action.type, "orchestration_pipeline")
        self.assertEqual(internal_action.pipeline_id, "target-pipeline")
        self.assertEqual(internal_action.wait_for_completion, True)
        self.assertEqual(internal_action.bundle_id, "bundle-id")
        self.assertEqual(internal_action.execution_timeout, "120s")
        self.assertEqual(internal_action.depends_on, ["dep1"])
        self.assertEqual(internal_action.trigger_rule, "all_done")

    def test_convert_python_action_script(self):
        """Tests conversion of a simple Python script action."""
        v1_action_script = v1_protos.PythonAction(
            name="py-script",
            main_file_path="s.py",
            python_callable="f",
            depends_on=["dep1"],
        )
        internal_script = self.converter._convert_python_action(
            v1_action_script
        )
        self.assertIsInstance(
            internal_script, internal_actions.PythonScriptActionModel
        )
        self.assertEqual(internal_script.name, "py-script")
        self.assertEqual(internal_script.filename, "resolved/s.py")
        self.assertEqual(internal_script.depends_on, ["dep1"])

    def test_convert_python_action_virtualenv_inline_reqs(self):
        """Tests conversion of a Python venv action with inline requirements."""
        op_kwargs_struct = struct_pb2.Struct()
        op_kwargs_struct.update(
            {"someKey": "value", "nestedDict": {"anotherKey": 1}}
        )
        v1_action_venv_reqs = v1_protos.PythonAction(
            name="py-venv",
            main_file_path="v.py",
            python_callable="f",
            op_kwargs=op_kwargs_struct,
            environment=v1_protos.PythonEnvironment(
                requirements=v1_protos.PythonEnvironment.Requirements(
                    inline=v1_protos.PythonEnvironment.InlineRequirements(
                        list=["lib==1.0"]
                    )
                ),
                system_site_packages=True,
            ),
        )
        internal_venv = self.converter._convert_python_action(
            v1_action_venv_reqs
        )
        self.assertIsInstance(
            internal_venv, internal_actions.PythonVirtualenvActionModel
        )
        self.assertEqual(internal_venv.filename, "resolved/v.py")
        self.assertEqual(internal_venv.config.requirements, ["lib==1.0"])
        self.assertTrue(internal_venv.config.system_site_packages)
        self.assertEqual(
            internal_venv.config.op_kwargs,
            {
                "someKey": "value",
                "nestedDict": {"anotherKey": 1},
            },
        )

    def test_convert_python_action_virtualenv_path_reqs(self):
        """Tests conversion of a Python venv action with a requirements path."""
        v1_action_venv_path = v1_protos.PythonAction(
            name="py-venv-path",
            main_file_path="v.py",
            python_callable="f",
            environment=v1_protos.PythonEnvironment(
                requirements=v1_protos.PythonEnvironment.Requirements(
                    path="path/to/reqs.txt"
                )
            ),
        )
        internal_venv_path = self.converter._convert_python_action(
            v1_action_venv_path
        )
        self.assertIsInstance(
            internal_venv_path, internal_actions.PythonVirtualenvActionModel
        )
        self.assertEqual(internal_venv_path.filename, "resolved/v.py")
        self.assertEqual(
            internal_venv_path.config.requirements_path, "path/to/reqs.txt"
        )

    def test_convert_dataproc_gce_existing_cluster_action(self):
        """Tests converting a Dataproc GCE existing cluster action."""
        pyspark_gce_existing = v1_protos.PysparkAction(
            name="dp-gce-existing",
            main_file_path="main.py",
            execution_timeout="3600s",
            params={"param1": "value1"},
            engine=v1_protos.PysparkEngine(
                dataproc_on_gce=v1_protos.DataprocOnGceEngine(
                    existing_cluster=(
                        v1_protos.DataprocExistingClusterConfiguration(
                            cluster_name="my-cluster",
                            location="us-west1",
                            project_id="action-project",
                            properties={"propA": "valA"},
                            impersonation_chain=["sa@impersonate.com"],
                        )
                    )
                )
            ),
        )
        internal_gce_existing = self.converter._convert_dataproc_action(
            pyspark_gce_existing, "pyspark", self.defaults, self.labels
        )
        self.assertEqual(
            internal_gce_existing.filename, "gs://bucket/resolved/main.py"
        )
        self.assertEqual(
            internal_gce_existing.engine.engine_type, "dataproc-gce"
        )
        self.assertEqual(internal_gce_existing.engine.cluster_mode, "existing")
        self.assertEqual(
            internal_gce_existing.config.cluster_name, "my-cluster"
        )
        self.assertEqual(internal_gce_existing.region, "us-west1")
        self.assertEqual(
            internal_gce_existing.config.project_id, "action-project"
        )
        self.assertEqual(
            internal_gce_existing.config.properties, {"propA": "valA"}
        )
        self.assertEqual(
            internal_gce_existing.impersonation_chain, ["sa@impersonate.com"]
        )
        self.assertEqual(internal_gce_existing.execution_timeout, "3600s")
        self.assertEqual(internal_gce_existing.params, {"param1": "value1"})
        self.assertEqual(internal_gce_existing.labels, self.labels)

    def test_convert_dataproc_gce_existing_cluster_action_with_defaults(self):
        """Tests converting a Dataproc GCE existing cluster action using defaults."""
        pyspark_gce_existing_defaults = v1_protos.PysparkAction(
            name="dp-gce-existing-defaults",
            main_file_path="main.py",
            engine=v1_protos.PysparkEngine(
                dataproc_on_gce=v1_protos.DataprocOnGceEngine(
                    existing_cluster=(
                        v1_protos.DataprocExistingClusterConfiguration(
                            cluster_name="my-cluster",
                            # No location or project_id, should use defaults
                        )
                    )
                )
            ),
        )
        internal_gce_existing_defaults = (
            self.converter._convert_dataproc_action(
                pyspark_gce_existing_defaults,
                "pyspark",
                self.defaults,
                self.labels,
            )
        )
        self.assertEqual(
            internal_gce_existing_defaults.filename,
            "gs://bucket/resolved/main.py",
        )
        self.assertEqual(
            internal_gce_existing_defaults.region, "default-location"
        )
        self.assertEqual(
            internal_gce_existing_defaults.config.project_id, "default-project"
        )
        self.assertEqual(internal_gce_existing_defaults.labels, self.labels)

    def test_convert_dataproc_gce_ephemeral_inline_config_action(self):
        """Tests converting a Dataproc GCE ephemeral cluster with inline config."""
        cluster_config_struct = struct_pb2.Struct()
        cluster_config_struct.update({"config_bucket": "some-bucket"})
        notebook_gce_ephemeral = v1_protos.NotebookAction(
            name="dp-gce-ephemeral",
            main_file_path="main.ipynb",
            params={"nb_param": "nb_val"},
            engine=v1_protos.NotebookEngine(
                dataproc_on_gce=v1_protos.DataprocOnGceEngine(
                    ephemeral_cluster=(
                        v1_protos.DataprocEphemeralConfiguration(
                            cluster_name="temp-cluster",
                            location="us-west1",
                            project_id="proj",
                            properties={"propB": "valB"},
                            resource_profile=(
                                v1_protos.DataprocClusterResourceProfile(
                                    inline=v1_protos.DataprocClusterResourceProfile.InlineConfig(
                                        cluster_config=cluster_config_struct
                                    )
                                )
                            ),
                        )
                    )
                )
            ),
        )
        internal_gce_eph = self.converter._convert_dataproc_action(
            notebook_gce_ephemeral, "notebook", self.defaults, self.labels
        )
        self.assertEqual(
            internal_gce_eph.filename, "gs://bucket/resolved/main.ipynb"
        )
        self.assertEqual(internal_gce_eph.type, "notebook")
        self.assertEqual(internal_gce_eph.engine.cluster_mode, "ephemeral")
        self.assertEqual(internal_gce_eph.config.cluster_name, "temp-cluster")
        self.assertEqual(internal_gce_eph.region, "us-west1")
        self.assertEqual(internal_gce_eph.config.project_id, "proj")
        self.assertEqual(internal_gce_eph.config.properties, {"propB": "valB"})
        self.assertEqual(
            internal_gce_eph.config.cluster_config,
            {"config_bucket": "some-bucket"},
        )
        self.assertEqual(internal_gce_eph.params, {"nb_param": "nb_val"})
        self.assertEqual(internal_gce_eph.labels, self.labels)

    def test_convert_dataproc_gce_ephemeral_path_config_action(self):
        """Tests converting a Dataproc GCE ephemeral cluster with path config."""
        self.file_manager.read.return_value = (
            "definition:\n  config:\n    clusterTier: CLUSTER_TIER_STANDARD"
        )
        notebook_gce_ephemeral_path = v1_protos.NotebookAction(
            name="dp-gce-ephemeral-path",
            main_file_path="main.ipynb",
            engine=v1_protos.NotebookEngine(
                dataproc_on_gce=v1_protos.DataprocOnGceEngine(
                    ephemeral_cluster=(
                        v1_protos.DataprocEphemeralConfiguration(
                            cluster_name="temp-cluster",
                            location="us-west1",
                            project_id="proj",
                            resource_profile=(
                                v1_protos.DataprocClusterResourceProfile(
                                    path="gs://bucket/cluster.json"
                                )
                            ),
                        )
                    )
                )
            ),
        )
        internal_gce_eph_path = self.converter._convert_dataproc_action(
            notebook_gce_ephemeral_path, "notebook", self.defaults, self.labels
        )
        self.assertEqual(
            internal_gce_eph_path.filename, "gs://bucket/resolved/main.ipynb"
        )
        self.assertEqual(
            internal_gce_eph_path.config.cluster_config,
            {"cluster_tier": "CLUSTER_TIER_STANDARD"},
        )
        self.assertEqual(internal_gce_eph_path.labels, self.labels)
        self.assertIsNone(
            getattr(internal_gce_eph_path.config, "cluster_config_path", None)
        )

    def test_convert_dataproc_gce_ephemeral_inline_config_with_overrides(self):
        """Tests GCE ephemeral cluster with inline config and overrides."""
        base_config_struct = struct_pb2.Struct()
        base_config_struct.update(
            {
                "gceClusterConfig": {
                    "metadata": {"test": "true", "override": "true"}
                }
            }
        )
        override_config_struct = struct_pb2.Struct()
        override_config_struct.update(
            {
                "gceClusterConfig": {
                    "metadata": {"override": "false", "overridden": "true"},
                }
            }
        )

        action = v1_protos.NotebookAction(
            name="dp-gce-eph-inline-override",
            main_file_path="main.ipynb",
            engine=v1_protos.NotebookEngine(
                dataproc_on_gce=v1_protos.DataprocOnGceEngine(
                    ephemeral_cluster=v1_protos.DataprocEphemeralConfiguration(
                        resource_profile=v1_protos.DataprocClusterResourceProfile(
                            inline=v1_protos.DataprocClusterResourceProfile.InlineConfig(
                                config=base_config_struct
                            ),
                            overrides=v1_protos.DataprocClusterResourceProfile.InlineConfig(
                                config=override_config_struct
                            ),
                        )
                    )
                )
            ),
        )

        internal_action = self.converter._convert_dataproc_action(
            action, "notebook", self.defaults, self.labels
        )

        expected_config = {
            "gce_cluster_config": {
                "metadata": {
                    "test": "true",
                    "override": "false",
                    "overridden": "true",
                },
            }
        }
        self.assertEqual(internal_action.config.cluster_config, expected_config)
        self.assertEqual(internal_action.labels, self.labels)

    def test_convert_dataproc_gce_ephemeral_path_config_with_overrides(self):
        """Tests GCE ephemeral cluster with path config and overrides."""
        self.file_manager.read.return_value = "definition:\n  config:\n    gceClusterConfig:\n      metadata:\n        test: 'true'\n        override: 'true'"
        override_config_struct = struct_pb2.Struct()
        override_config_struct.update(
            {
                "gceClusterConfig": {
                    "metadata": {"override": "false", "overridden": "true"}
                }
            }
        )

        action = v1_protos.NotebookAction(
            name="dp-gce-eph-path-override",
            main_file_path="main.ipynb",
            engine=v1_protos.NotebookEngine(
                dataproc_on_gce=v1_protos.DataprocOnGceEngine(
                    ephemeral_cluster=v1_protos.DataprocEphemeralConfiguration(
                        resource_profile=v1_protos.DataprocClusterResourceProfile(
                            path="gs://bucket/cluster.yaml",
                            overrides=v1_protos.DataprocClusterResourceProfile.InlineConfig(
                                config=override_config_struct
                            ),
                        )
                    )
                )
            ),
        )

        internal_action = self.converter._convert_dataproc_action(
            action, "notebook", self.defaults, self.labels
        )

        expected_config = {
            "gce_cluster_config": {
                "metadata": {
                    "test": "true",
                    "override": "false",
                    "overridden": "true",
                },
            }
        }
        self.assertEqual(internal_action.config.cluster_config, expected_config)
        self.assertEqual(internal_action.labels, self.labels)

    def test_convert_dataproc_serverless_inline_config_action(self):
        """Tests converting a Dataproc Serverless action with inline config."""
        runtime_config = struct_pb2.Struct()
        runtime_config.update(
            {"version": "2.1", "properties": {"spark.executor.instances": "2"}}
        )
        env_config = struct_pb2.Struct()
        env_config.update({"executionConfig": {"subnetworkUri": "some-uri"}})
        pyspark_serverless_inline = v1_protos.PysparkAction(
            name="dp-serverless-inline",
            main_file_path="main.py",
            engine=v1_protos.PysparkEngine(
                dataproc_serverless=v1_protos.DataprocServerlessBatchEngine(
                    location="us-west1",
                    resource_profile=v1_protos.DataprocBatchResourceProfile(
                        inline=(
                            v1_protos.DataprocBatchResourceProfile.InlineConfig(
                                runtime_config=runtime_config,
                                environment_config=env_config,
                            )
                        )
                    ),
                )
            ),
        )
        internal_serverless_inline = self.converter._convert_dataproc_action(
            pyspark_serverless_inline, "pyspark", self.defaults, self.labels
        )
        self.assertEqual(
            internal_serverless_inline.filename,
            "gs://bucket/resolved/main.py",
        )
        self.assertEqual(
            internal_serverless_inline.engine.engine_type, "dataproc-serverless"
        )
        self.assertEqual(internal_serverless_inline.region, "us-west1")
        self.assertEqual(
            internal_serverless_inline.config.resource_profile.runtime_config,
            {"version": "2.1", "properties": {"spark.executor.instances": "2"}},
        )
        self.assertEqual(
            internal_serverless_inline.config.resource_profile.environment_config,
            {"execution_config": {"subnetwork_uri": "some-uri"}},
        )
        self.assertEqual(internal_serverless_inline.labels, self.labels)

    def test_convert_dataproc_serverless_with_defaults_action(self):
        """Tests converting a Dataproc Serverless action using defaults."""
        self.file_manager.read.return_value = "{}"

        pyspark_serverless_defaults = v1_protos.PysparkAction(
            name="dp-serverless-defaults",
            main_file_path="main.py",
            engine=v1_protos.PysparkEngine(
                dataproc_serverless=v1_protos.DataprocServerlessBatchEngine(
                    # No location, should use default
                    resource_profile=v1_protos.DataprocBatchResourceProfile(
                        path="gs://bucket/config.json"
                    )
                )
            ),
        )
        internal_serverless_defaults = self.converter._convert_dataproc_action(
            pyspark_serverless_defaults, "pyspark", self.defaults, self.labels
        )
        self.assertEqual(
            internal_serverless_defaults.filename,
            "gs://bucket/resolved/main.py",
        )
        self.assertEqual(
            internal_serverless_defaults.region, "default-location"
        )
        self.assertEqual(internal_serverless_defaults.labels, self.labels)

    def test_convert_dataproc_serverless_path_config_action(self):
        """Tests converting a Dataproc Serverless action with path config."""
        self.file_manager.read.return_value = (
            "definition:\n"
            "  runtimeConfig:\n"
            "    version: '2.2'\n"
            "    properties:\n"
            "      spark.some.prop: 'value'\n"
            "  environmentConfig:\n"
            "    executionConfig:\n"
            "      subnetworkUri: 'some-uri'"
        )
        pyspark_serverless_path = v1_protos.PysparkAction(
            name="dp-serverless-path",
            main_file_path="main.py",
            engine=v1_protos.PysparkEngine(
                dataproc_serverless=v1_protos.DataprocServerlessBatchEngine(
                    location="us-west1",
                    resource_profile=v1_protos.DataprocBatchResourceProfile(
                        path="gs://bucket/config.json"
                    ),
                )
            ),
        )
        internal_serverless_path = self.converter._convert_dataproc_action(
            pyspark_serverless_path, "pyspark", self.defaults, self.labels
        )
        self.assertEqual(
            internal_serverless_path.filename, "gs://bucket/resolved/main.py"
        )
        self.assertEqual(
            internal_serverless_path.config.resource_profile.runtime_config,
            {"version": "2.2", "properties": {"spark.some.prop": "value"}},
        )
        self.assertEqual(
            internal_serverless_path.config.resource_profile.environment_config,
            {"execution_config": {"subnetwork_uri": "some-uri"}},
        )
        self.assertEqual(internal_serverless_path.labels, self.labels)

    def test_convert_dataproc_serverless_inline_config_with_overrides(self):
        """Tests a Dataproc Serverless action with inline config and overrides."""
        base_runtime_config = struct_pb2.Struct()
        base_runtime_config.update(
            {
                "version": "2.1",
                "properties": {"test": "true", "override": "true"},
            }
        )
        base_env_config = struct_pb2.Struct()
        base_env_config.update(
            {"executionConfig": {"subnetworkUri": "base-uri"}}
        )

        override_env_config = struct_pb2.Struct()
        override_env_config.update(
            {"executionConfig": {"subnetworkUri": "override-uri"}}
        )

        override_runtime_config = struct_pb2.Struct()
        override_runtime_config.update(
            {
                "version": "2.1",
                "properties": {"test": "false", "overridden": "true"},
            }
        )

        action = v1_protos.PysparkAction(
            name="dp-serverless-inline-override",
            main_file_path="main.py",
            engine=v1_protos.PysparkEngine(
                dataproc_serverless=v1_protos.DataprocServerlessBatchEngine(
                    resource_profile=v1_protos.DataprocBatchResourceProfile(
                        inline=v1_protos.DataprocBatchResourceProfile.InlineConfig(
                            runtime_config=base_runtime_config,
                            environment_config=base_env_config,
                        ),
                        overrides=v1_protos.DataprocBatchResourceProfile.InlineConfig(
                            runtime_config=override_runtime_config,
                            environment_config=override_env_config,
                        ),
                    )
                )
            ),
        )

        internal_action = self.converter._convert_dataproc_action(
            action, "pyspark", self.defaults, self.labels
        )

        expected_runtime = {
            "version": "2.1",
            "properties": {
                "test": "false",
                "override": "true",
                "overridden": "true",
            },
        }
        expected_env = {
            "execution_config": {
                "subnetwork_uri": "override-uri",
            }
        }
        self.assertEqual(
            internal_action.config.resource_profile.runtime_config,
            expected_runtime,
        )
        self.assertEqual(
            internal_action.config.resource_profile.environment_config,
            expected_env,
        )
        self.assertEqual(internal_action.labels, self.labels)

    def test_convert_dataproc_serverless_path_config_with_overrides(self):
        """Tests a Dataproc Serverless action with path config and overrides."""
        self.file_manager.read.return_value = (
            "definition:\n"
            "  runtimeConfig:\n"
            "    version: '2.1'\n"
            "    properties:\n"
            "      test: 'true'\n"
        )
        override_runtime_config = struct_pb2.Struct()
        override_runtime_config.update(
            {"properties": {"test": "false", "overridden": "true"}}
        )

        action = v1_protos.PysparkAction(
            name="dp-serverless-path-override",
            main_file_path="main.py",
            engine=v1_protos.PysparkEngine(
                dataproc_serverless=v1_protos.DataprocServerlessBatchEngine(
                    resource_profile=v1_protos.DataprocBatchResourceProfile(
                        path="gs://bucket/config.yaml",
                        overrides=v1_protos.DataprocBatchResourceProfile.InlineConfig(
                            runtime_config=override_runtime_config
                        ),
                    )
                )
            ),
        )

        internal_action = self.converter._convert_dataproc_action(
            action, "pyspark", self.defaults, self.labels
        )

        expected_runtime = {
            "version": "2.1",
            "properties": {"test": "false", "overridden": "true"},
        }
        self.assertEqual(
            internal_action.config.resource_profile.runtime_config,
            expected_runtime,
        )
        self.assertEqual(internal_action.labels, self.labels)

    def test_convert_dataproc_action_with_py_files(self):
        """Tests converting a Dataproc action with py_files to GCS blob references."""
        pyspark_action = v1_protos.PysparkAction(
            name="dp-py-files",
            main_file_path="main.py",
            py_files=["scripts/helper.py", "lib/common.py"],
            engine=v1_protos.PysparkEngine(
                dataproc_on_gce=v1_protos.DataprocOnGceEngine(
                    existing_cluster=v1_protos.DataprocExistingClusterConfiguration(
                        cluster_name="my-cluster",
                    )
                )
            ),
        )

        internal_action = self.converter._convert_dataproc_action(
            pyspark_action, "pyspark", self.defaults, self.labels
        )

        self.assertEqual(
            internal_action.filename, "gs://bucket/resolved/main.py"
        )
        self.assertEqual(
            internal_action.py_files,
            [
                "gs://bucket/resolved/scripts/helper.py",
                "gs://bucket/resolved/lib/common.py",
            ],
        )

    def test_convert_dataproc_action_with_archive_uris(self):
        """Tests converting a Dataproc action with archive_uris (both with and without aliases)."""
        pyspark_action = v1_protos.PysparkAction(
            name="dp-archives",
            main_file_path="main.py",
            archive_uris=[
                "archives/deps.zip",
                "archives/env.tar.gz#env",
                "path/to/virtualenv.zip#venv",
            ],
            engine=v1_protos.PysparkEngine(
                dataproc_on_gce=v1_protos.DataprocOnGceEngine(
                    existing_cluster=v1_protos.DataprocExistingClusterConfiguration(
                        cluster_name="my-cluster",
                    )
                )
            ),
        )

        internal_action = self.converter._convert_dataproc_action(
            pyspark_action, "pyspark", self.defaults, self.labels
        )

        self.assertEqual(
            internal_action.filename, "gs://bucket/resolved/main.py"
        )
        self.assertEqual(
            internal_action.archives,
            [
                "gs://bucket/resolved/archives/deps.zip",
                "gs://bucket/resolved/archives/env.tar.gz#env",
                "gs://bucket/resolved/path/to/virtualenv.zip#venv",
            ],
        )

    def test_convert_dataproc_notebook_action_with_archive_uris(self):
        """Tests converting a Dataproc notebook action with archive_uris."""
        notebook_action = v1_protos.NotebookAction(
            name="dp-nb-archives",
            main_file_path="main.ipynb",
            archive_uris=[
                "archives/data.zip",
                "archives/conda.tar.gz#environment",
            ],
            engine=v1_protos.NotebookEngine(
                dataproc_serverless=v1_protos.DataprocServerlessBatchEngine(
                    location="us-central1",
                    resource_profile=v1_protos.DataprocBatchResourceProfile(
                        inline=v1_protos.DataprocBatchResourceProfile.InlineConfig()
                    ),
                )
            ),
        )

        internal_action = self.converter._convert_dataproc_action(
            notebook_action, "notebook", self.defaults, self.labels
        )

        self.assertEqual(
            internal_action.filename, "gs://bucket/resolved/main.ipynb"
        )
        self.assertEqual(
            internal_action.archives,
            [
                "gs://bucket/resolved/archives/data.zip",
                "gs://bucket/resolved/archives/conda.tar.gz#environment",
            ],
        )
        self.assertIsNone(internal_action.output_uri_prefix)

    def test_convert_dataproc_notebook_action_with_output_uri_prefix(self):
        """Tests converting a Dataproc notebook action with output_uri_prefix."""
        notebook_action = v1_protos.NotebookAction(
            name="dp-nb-custom-output",
            main_file_path="main.ipynb",
            output_uri_prefix="gs://custom-bucket/notebooks/archive/",
            engine=v1_protos.NotebookEngine(
                dataproc_serverless=v1_protos.DataprocServerlessBatchEngine(
                    location="us-central1",
                    resource_profile=v1_protos.DataprocBatchResourceProfile(
                        inline=v1_protos.DataprocBatchResourceProfile.InlineConfig()
                    ),
                )
            ),
        )

        internal_action = self.converter._convert_dataproc_action(
            notebook_action, "notebook", self.defaults, self.labels
        )

        self.assertEqual(
            internal_action.output_uri_prefix,
            "gs://custom-bucket/notebooks/archive/",
        )

    def test_resolve_archive_uri(self):
        """Tests _resolve_archive_uri helper with empty strings, relative paths, and aliases."""
        self.assertEqual(self.converter._resolve_archive_uri(""), "")
        self.assertEqual(self.converter._resolve_archive_uri(None), "")
        self.assertEqual(
            self.converter._resolve_archive_uri("env.tar.gz"),
            "gs://bucket/resolved/env.tar.gz",
        )
        self.assertEqual(
            self.converter._resolve_archive_uri("env.tar.gz#my_env"),
            "gs://bucket/resolved/env.tar.gz#my_env",
        )
        self.assertEqual(
            self.converter._resolve_archive_uri(
                "path/to/archive.zip#custom_alias"
            ),
            "gs://bucket/resolved/path/to/archive.zip#custom_alias",
        )

    def test_convert_sql_action_dataproc_path(self):
        """Tests SQL action with query path targeting Dataproc engines resolves to GCS blob reference."""
        # Dataproc Serverless
        sql_dp_serverless = v1_protos.SqlAction(
            name="dp-sql-serverless-path",
            query=v1_protos.Query(path="queries/query.sql"),
            engine=v1_protos.SqlEngine(
                dataproc_serverless=v1_protos.DataprocServerlessBatchEngine(
                    location="us-central1",
                    resource_profile=v1_protos.DataprocBatchResourceProfile(
                        inline=v1_protos.DataprocBatchResourceProfile.InlineConfig()
                    ),
                )
            ),
        )

        internal_dp_serverless = self.converter._convert_sql_action(
            sql_dp_serverless, self.defaults, self.labels
        )

        self.assertEqual(
            internal_dp_serverless.filename,
            "gs://bucket/resolved/queries/query.sql",
        )
        self.assertIsNone(internal_dp_serverless.query)

        # Dataproc on GCE
        sql_dp_gce = v1_protos.SqlAction(
            name="dp-sql-gce-path",
            query=v1_protos.Query(path="queries/query.sql"),
            engine=v1_protos.SqlEngine(
                dataproc_on_gce=v1_protos.DataprocOnGceEngine(
                    existing_cluster=v1_protos.DataprocExistingClusterConfiguration(
                        cluster_name="my-cluster",
                    )
                )
            ),
        )

        internal_dp_gce = self.converter._convert_sql_action(
            sql_dp_gce, self.defaults, self.labels
        )

        self.assertEqual(
            internal_dp_gce.filename,
            "gs://bucket/resolved/queries/query.sql",
        )
        self.assertIsNone(internal_dp_gce.query)

    def test_convert_sql_action_bq_inline(self):
        """Tests conversion of a BigQuery action with an inline query."""
        sql_bq_inline = v1_protos.SqlAction(
            name="bq-inline",
            execution_timeout="1h",
            query=v1_protos.Query(inline="SELECT 1"),
            engine=v1_protos.SqlEngine(
                bigquery=v1_protos.BigQueryEngine(
                    location="US",
                    destination_table="p.d.t",
                    impersonation_chain=["sa@impersonate.com"],
                )
            ),
        )
        internal_bq_inline = self.converter._convert_sql_action(
            sql_bq_inline, self.defaults, self.labels
        )
        self.assertIsInstance(
            internal_bq_inline, internal_actions.BqOperationActionModel
        )
        self.assertEqual(internal_bq_inline.query, "SELECT 1")
        self.assertIsNone(internal_bq_inline.filename)
        self.assertEqual(internal_bq_inline.config.location, "US")
        self.assertEqual(internal_bq_inline.config.destination_table, "p.d.t")
        self.assertEqual(internal_bq_inline.execution_timeout, "1h")
        self.assertEqual(internal_bq_inline.labels, self.labels)

    def test_convert_sql_action_bq_with_defaults(self):
        """Tests conversion of a BigQuery action using default location."""
        sql_bq_defaults = v1_protos.SqlAction(
            name="bq-defaults",
            query=v1_protos.Query(inline="SELECT 1"),
            engine=v1_protos.SqlEngine(
                bigquery=v1_protos.BigQueryEngine(
                    # No location, should use default
                    destination_table="p.d.t",
                )
            ),
        )
        internal_bq_defaults = self.converter._convert_sql_action(
            sql_bq_defaults, self.defaults, self.labels
        )
        self.assertEqual(
            internal_bq_defaults.config.location, "default-location"
        )
        self.assertEqual(internal_bq_defaults.labels, self.labels)

    def test_convert_sql_action_bq_path(self):
        """Tests conversion of a BigQuery action with a query path."""
        sql_bq_path = v1_protos.SqlAction(
            name="bq-path",
            query=v1_protos.Query(path="path/to/query.sql"),
            engine=v1_protos.SqlEngine(
                bigquery=v1_protos.BigQueryEngine(location="US")
            ),
        )
        internal_bq_path = self.converter._convert_sql_action(
            sql_bq_path, self.defaults, self.labels
        )
        self.assertEqual(
            internal_bq_path.filename, "resolved/path/to/query.sql"
        )
        self.assertEqual(internal_bq_path.labels, self.labels)

    def test_convert_sql_action_dataproc_serverless(self):
        """Tests conversion of a Dataproc Serverless SQL action."""
        runtime_config = struct_pb2.Struct()
        runtime_config.update({"version": "2.1"})
        sql_dp_serverless_inline = v1_protos.SqlAction(
            name="dp-sql-inline",
            query=v1_protos.Query(inline="SELECT 1"),
            params={"test_param": "test_value"},
            engine=v1_protos.SqlEngine(
                dataproc_serverless=v1_protos.DataprocServerlessBatchEngine(
                    location="us-west1",
                    impersonation_chain=["sa@impersonate.com"],
                    resource_profile=v1_protos.DataprocBatchResourceProfile(
                        inline=(
                            v1_protos.DataprocBatchResourceProfile.InlineConfig(
                                runtime_config=runtime_config
                            )
                        )
                    ),
                )
            ),
        )
        internal_dp_sql_inline = self.converter._convert_sql_action(
            sql_dp_serverless_inline, self.defaults, self.labels
        )

        self.assertIsInstance(
            internal_dp_sql_inline, internal_actions.DataprocOperatorActionModel
        )
        self.assertEqual(internal_dp_sql_inline.name, "dp-sql-inline")
        self.assertEqual(internal_dp_sql_inline.type, "sql")
        self.assertEqual(internal_dp_sql_inline.query, "SELECT 1")
        self.assertIsNone(internal_dp_sql_inline.filename)
        self.assertEqual(
            internal_dp_sql_inline.engine.engine_type, "dataproc-serverless"
        )
        self.assertEqual(internal_dp_sql_inline.region, "us-west1")
        self.assertEqual(
            internal_dp_sql_inline.impersonation_chain, ["sa@impersonate.com"]
        )
        self.assertEqual(
            internal_dp_sql_inline.config.resource_profile.runtime_config,
            {"version": "2.1"},
        )
        self.assertEqual(internal_dp_sql_inline.labels, self.labels)
        self.assertEqual(
            internal_dp_sql_inline.params, {"test_param": "test_value"}
        )

    def test_convert_sql_action_dataproc_gce_existing(self):
        """Tests conversion of a Dataproc GCE Existing Cluster SQL action."""
        sql_dp_gce_existing = v1_protos.SqlAction(
            name="dp-gce-existing-sql",
            query=v1_protos.Query(inline="SELECT 1"),
            engine=v1_protos.SqlEngine(
                dataproc_on_gce=v1_protos.DataprocOnGceEngine(
                    existing_cluster=v1_protos.DataprocExistingClusterConfiguration(
                        cluster_name="my-cluster",
                        location="us-central1",
                        project_id="my-project",
                    )
                )
            ),
        )
        internal_dp_sql = self.converter._convert_sql_action(
            sql_dp_gce_existing, self.defaults, self.labels
        )

        self.assertIsInstance(
            internal_dp_sql, internal_actions.DataprocOperatorActionModel
        )
        self.assertEqual(internal_dp_sql.name, "dp-gce-existing-sql")
        self.assertEqual(internal_dp_sql.type, "sql")
        self.assertEqual(internal_dp_sql.query, "SELECT 1")
        self.assertEqual(internal_dp_sql.engine.engine_type, "dataproc-gce")
        self.assertEqual(internal_dp_sql.engine.cluster_mode, "existing")
        self.assertEqual(internal_dp_sql.region, "us-central1")
        self.assertEqual(internal_dp_sql.config.cluster_name, "my-cluster")

    def test_convert_sql_action_dataproc_gce_ephemeral(self):
        """Tests conversion of a Dataproc GCE Ephemeral Cluster SQL action."""
        cluster_config_struct = struct_pb2.Struct()
        cluster_config_struct.update({"config_bucket": "some-bucket"})
        sql_dp_gce_ephemeral = v1_protos.SqlAction(
            name="dp-gce-eph-sql",
            query=v1_protos.Query(inline="SELECT 1"),
            engine=v1_protos.SqlEngine(
                dataproc_on_gce=v1_protos.DataprocOnGceEngine(
                    ephemeral_cluster=v1_protos.DataprocEphemeralConfiguration(
                        cluster_name="temp-cluster",
                        location="us-central1",
                        project_id="my-project",
                        resource_profile=v1_protos.DataprocClusterResourceProfile(
                            inline=v1_protos.DataprocClusterResourceProfile.InlineConfig(
                                cluster_config=cluster_config_struct
                            )
                        ),
                    )
                )
            ),
        )
        internal_dp_sql = self.converter._convert_sql_action(
            sql_dp_gce_ephemeral, self.defaults, self.labels
        )

        self.assertIsInstance(
            internal_dp_sql, internal_actions.DataprocOperatorActionModel
        )
        self.assertEqual(internal_dp_sql.name, "dp-gce-eph-sql")
        self.assertEqual(internal_dp_sql.type, "sql")
        self.assertEqual(internal_dp_sql.query, "SELECT 1")
        self.assertEqual(internal_dp_sql.engine.engine_type, "dataproc-gce")
        self.assertEqual(internal_dp_sql.engine.cluster_mode, "ephemeral")
        self.assertEqual(internal_dp_sql.region, "us-central1")
        self.assertEqual(internal_dp_sql.config.cluster_name, "temp-cluster")
        self.assertEqual(
            internal_dp_sql.config.cluster_config,
            {"config_bucket": "some-bucket"},
        )

    def test_convert_sql_action_bigquery_with_params(self):
        """Tests conversion of a BigQuery SQL action with parameters."""
        sql_bq_inline = v1_protos.SqlAction(
            name="bq-sql-params",
            query=v1_protos.Query(inline="SELECT 1"),
            engine=v1_protos.SqlEngine(bigquery=v1_protos.BigQueryEngine()),
            params={"test_param": "test_value"},
        )

        internal_bq_sql_inline = self.converter._convert_sql_action(
            sql_bq_inline, self.defaults, self.labels
        )

        self.assertEqual(
            internal_bq_sql_inline.params, {"test_param": "test_value"}
        )

    def test_convert_sql_action_unknown_engine(self):
        """Tests that an unknown SQL engine type raises a TypeError."""
        sql_unknown_engine = v1_protos.SqlAction(
            name="unknown-sql",
            query=v1_protos.Query(inline="SELECT 1"),
            engine=v1_protos.SqlEngine(),
        )
        with self.assertRaisesRegex(TypeError, "Unknown SQL engine type"):
            self.converter._convert_sql_action(
                sql_unknown_engine, self.defaults, self.labels
            )

    def test_convert_pipeline_action_dbt_local(self):
        """Tests conversion of a dbt local execution action."""
        dbt_action = v1_protos.PipelineAction(
            name="dbt-task",
            depends_on=["dep1"],
            framework=v1_protos.PipelineFramework(
                dbt=v1_protos.DbtFrameworkSpec(
                    airflow_worker=v1_protos.DbtAirflowExecution(
                        project_directory_path="dbt/project",
                        select_models=["model1"],
                    )
                )
            ),
        )
        internal_dbt = self.converter._convert_pipeline_action(
            dbt_action, self.defaults
        )
        self.assertIsInstance(internal_dbt, internal_actions.DBTActionModel)
        self.assertEqual(internal_dbt.source.path, "resolved/dbt/project")
        self.assertEqual(
            internal_dbt.invocations,
            [
                internal_actions.DbtInvocationModel(
                    command="run",
                    select=["model1"],
                )
            ],
        )
        self.assertIsNone(internal_dbt.params)

    def test_convert_pipeline_action_dbt_local_with_params(self):
        """Tests conversion of a dbt local execution action with params."""
        dbt_action = v1_protos.PipelineAction(
            name="dbt-task-params",
            depends_on=["dep1"],
            params={"my_param": "my_value"},
            framework=v1_protos.PipelineFramework(
                dbt=v1_protos.DbtFrameworkSpec(
                    airflow_worker=v1_protos.DbtAirflowExecution(
                        project_directory_path="dbt/project",
                    )
                )
            ),
        )
        internal_dbt = self.converter._convert_pipeline_action(
            dbt_action, self.defaults
        )
        self.assertIsInstance(internal_dbt, internal_actions.DBTActionModel)
        self.assertEqual(internal_dbt.source.path, "resolved/dbt/project")
        self.assertEqual(internal_dbt.params, {"my_param": "my_value"})
        self.assertEqual(
            internal_dbt.invocations,
            [
                internal_actions.DbtInvocationModel(
                    command="run",
                    select=[],
                )
            ],
        )

    def test_convert_pipeline_action_dbt_with_invocations(self):
        """Tests conversion of a dbt action with structured invocations."""
        op_args = struct_pb2.Struct()
        op_args.update(
            {
                "role": "reporter",
                "dry_run": False,
                "days": 7,
                "ratio": 0.5,
                "tables": ["orders", "users"],
            }
        )
        dbt_action = v1_protos.PipelineAction(
            name="dbt-task-invocations",
            framework=v1_protos.PipelineFramework(
                dbt=v1_protos.DbtFrameworkSpec(
                    airflow_worker=v1_protos.DbtAirflowExecution(
                        project_directory_path="dbt/project",
                    ),
                    output_gcs_uri="gs://my-bucket/dbt-outputs/",
                    invocations=[
                        v1_protos.DbtInvocation(command="deps"),
                        v1_protos.DbtInvocation(command="source freshness"),
                        v1_protos.DbtInvocation(
                            command="run-operation",
                            macro="grant_select",
                            args=op_args,
                        ),
                        v1_protos.DbtInvocation(command="seed"),
                        v1_protos.DbtInvocation(
                            command="build",
                            select=["tag:nightly", "my_model+"],
                            exclude=["old_model"],
                            vars={"env": "prod"},
                            full_refresh=True,
                            fail_fast=True,
                            threads=4,
                            target="prod",
                            extra_args=["--store-failures"],
                        ),
                    ],
                )
            ),
        )
        internal_dbt = self.converter._convert_pipeline_action(
            dbt_action, self.defaults
        )
        self.assertIsInstance(internal_dbt, internal_actions.DBTActionModel)
        self.assertEqual(internal_dbt.source.path, "resolved/dbt/project")
        self.assertEqual(
            internal_dbt.output_gcs_uri, "gs://my-bucket/dbt-outputs/"
        )
        self.assertEqual(
            internal_dbt.invocations,
            [
                internal_actions.DbtInvocationModel(command="deps"),
                internal_actions.DbtInvocationModel(command="source freshness"),
                internal_actions.DbtInvocationModel(
                    command="run-operation",
                    macro="grant_select",
                    args={
                        "role": "reporter",
                        "dry_run": False,
                        "days": 7,
                        "ratio": 0.5,
                        "tables": ["orders", "users"],
                    },
                ),
                internal_actions.DbtInvocationModel(command="seed"),
                internal_actions.DbtInvocationModel(
                    command="build",
                    select=["tag:nightly", "my_model+"],
                    exclude=["old_model"],
                    vars={"env": "prod"},
                    full_refresh=True,
                    fail_fast=True,
                    threads=4,
                    target="prod",
                    extra_args=["--store-failures"],
                ),
            ],
        )

    def test_convert_pipeline_action_dbt_select_models_and_invocations_mutually_exclusive(
        self,
    ):
        """Tests that setting both select_models and invocations raises ValueError."""
        dbt_action = v1_protos.PipelineAction(
            name="dbt-task-conflict",
            framework=v1_protos.PipelineFramework(
                dbt=v1_protos.DbtFrameworkSpec(
                    airflow_worker=v1_protos.DbtAirflowExecution(
                        project_directory_path="dbt/project",
                        select_models=["legacy_model"],
                    ),
                    invocations=[
                        v1_protos.DbtInvocation(
                            command="test",
                            select=["new_model"],
                        )
                    ],
                )
            ),
        )
        with self.assertRaisesRegex(
            ValueError,
            "Action dbt-task-conflict: 'select_models' and 'invocations' are mutually exclusive in DBT action.",
        ):
            self.converter._convert_pipeline_action(dbt_action, self.defaults)

    def test_convert_pipeline_action_dbt_with_knowledge_catalog_defaults(self):
        """Tests converting DBT action with minimal knowledge_catalog uses defaults."""
        dbt_action = v1_protos.PipelineAction(
            name="dbt-kc-defaults",
            framework=v1_protos.PipelineFramework(
                dbt=v1_protos.DbtFrameworkSpec(
                    airflow_worker=v1_protos.DbtAirflowExecution(
                        project_directory_path="dbt/project",
                    ),
                    knowledge_catalog=v1_protos.DbtKnowledgeCatalogConfig(
                        entry_group="my-dbt-group",
                    ),
                )
            ),
        )

        internal_dbt = self.converter._convert_pipeline_action(
            dbt_action, self.defaults
        )

        self.assertEqual(
            internal_dbt.knowledge_catalog,
            internal_actions.DbtKnowledgeCatalogModel(
                entry_group="my-dbt-group",
                project_id=self.defaults.project_id,
                location=self.defaults.location,
                storage_uri=None,
                aspects_only=False,
                skip_bigquery_link=False,
                include_entry_links=True,
                async_mode=True,
            ),
        )

    def test_convert_pipeline_action_dbt_with_knowledge_catalog_overrides(self):
        """Tests converting DBT action with explicit knowledge_catalog fields."""
        dbt_action = v1_protos.PipelineAction(
            name="dbt-kc-custom",
            framework=v1_protos.PipelineFramework(
                dbt=v1_protos.DbtFrameworkSpec(
                    airflow_worker=v1_protos.DbtAirflowExecution(
                        project_directory_path="dbt/project",
                    ),
                    knowledge_catalog=v1_protos.DbtKnowledgeCatalogConfig(
                        entry_group="custom-group",
                        location="europe-west1",
                        project_id="catalog-proj",
                        storage_uri="gs://catalog-bucket/dbt-imports/",
                        aspects_only=True,
                        skip_bigquery_link=True,
                        include_entry_links=False,
                        async_mode=False,
                    ),
                )
            ),
        )

        internal_dbt = self.converter._convert_pipeline_action(
            dbt_action, self.defaults
        )

        self.assertEqual(
            internal_dbt.knowledge_catalog,
            internal_actions.DbtKnowledgeCatalogModel(
                entry_group="custom-group",
                project_id="catalog-proj",
                location="europe-west1",
                storage_uri="gs://catalog-bucket/dbt-imports/",
                aspects_only=True,
                skip_bigquery_link=True,
                include_entry_links=False,
                async_mode=False,
            ),
        )

    def test_convert_pipeline_action_dbt_isolated_defaults(self):
        """Tests converting DBT isolated action with default invocation."""
        dbt_action = v1_protos.PipelineAction(
            name="dbt-k8s-default",
            params={"env": "prod"},
            framework=v1_protos.PipelineFramework(
                dbt=v1_protos.DbtFrameworkSpec(
                    isolated=v1_protos.DbtIsolatedExecution(
                        custom_image_uri="us-docker.pkg.dev/proj/repo/dbt:1.0",
                        project_directory_path="dbt/project",
                    ),
                    output_gcs_uri="gs://out-bucket/dbt/",
                )
            ),
        )

        internal_dbt = self.converter._convert_pipeline_action(
            dbt_action, self.defaults
        )

        self.assertIsInstance(internal_dbt, internal_actions.DBTActionModel)
        self.assertEqual(internal_dbt.execution_mode, "isolated")
        self.assertEqual(
            internal_dbt.source,
            internal_actions.DbtIsolatedExecutionModel(
                project_directory_path="gs://bucket/resolved/dbt/project",
                custom_image_uri="us-docker.pkg.dev/proj/repo/dbt:1.0",
                resources=None,
            ),
        )
        self.assertEqual(
            internal_dbt.invocations,
            [internal_actions.DbtInvocationModel(command="run")],
        )
        self.assertEqual(internal_dbt.params, {"env": "prod"})
        self.assertEqual(internal_dbt.output_gcs_uri, "gs://out-bucket/dbt/")
        self.assertIsNone(internal_dbt.lineage)
        self.assertIsNone(internal_dbt.knowledge_catalog)
        self.file_manager.resolve_path.assert_called_once_with("dbt/project")
        self.file_manager.to_gcs_uri.assert_called_once_with(
            "resolved/dbt/project"
        )
        self.file_manager.resolve_to_gcs_uri.assert_not_called()
        self.file_manager.get_blob_reference.assert_not_called()

    def test_convert_pipeline_action_dbt_isolated_with_resources_lineage_and_kc(
        self,
    ):
        """Tests DBT isolated with resources, OpenLineage, and KC include_entry_links default."""
        dbt_action = v1_protos.PipelineAction(
            name="dbt-k8s-ol-kc",
            framework=v1_protos.PipelineFramework(
                dbt=v1_protos.DbtFrameworkSpec(
                    isolated=v1_protos.DbtIsolatedExecution(
                        custom_image_uri="us-docker.pkg.dev/proj/repo/dbt:1.0",
                        project_directory_path="dbt/project",
                        resources=v1_protos.ComputeResources(
                            cpu="500m",
                            memory="2Gi",
                        ),
                    ),
                    invocations=[
                        v1_protos.DbtInvocation(
                            command="build",
                            select=["model_a"],
                            fail_fast=True,
                        )
                    ],
                    lineage=v1_protos.DbtLineageConfig(
                        namespace="prod-dbt",
                    ),
                    knowledge_catalog=v1_protos.DbtKnowledgeCatalogConfig(
                        entry_group="prod-dbt-group",
                    ),
                )
            ),
        )

        internal_dbt = self.converter._convert_pipeline_action(
            dbt_action, self.defaults
        )

        self.assertEqual(
            internal_dbt.source.resources,
            internal_actions.ComputeResourcesModel(cpu="500m", memory="2Gi"),
        )
        self.assertEqual(len(internal_dbt.invocations), 1)
        self.assertEqual(internal_dbt.invocations[0].command, "build")
        self.assertEqual(
            internal_dbt.lineage,
            internal_actions.DbtLineageModel(
                enabled=True,
                namespace="prod-dbt",
                transport_type="gcplineage",
                project_id=self.defaults.project_id,
                location=self.defaults.location,
            ),
        )
        self.assertEqual(
            internal_dbt.knowledge_catalog,
            internal_actions.DbtKnowledgeCatalogModel(
                entry_group="prod-dbt-group",
                project_id=self.defaults.project_id,
                location=self.defaults.location,
                storage_uri=None,
                aspects_only=False,
                skip_bigquery_link=False,
                include_entry_links=False,
                async_mode=True,
            ),
        )

    def test_convert_pipeline_action_dbt_isolated_lineage_modes(self):
        """Tests http, config_path, disabled, and explicit override lineage modes."""
        cases = [
            (
                "http",
                {
                    "url": "https://marquez.example.com",
                    "endpoint": "api/v1/lineage",
                },
                {
                    "enabled": True,
                    "transport_type": "http",
                    "url": "https://marquez.example.com",
                    "endpoint": "api/v1/lineage",
                },
                {"entry_group": "my-group", "include_entry_links": True},
            ),
            (
                "config_path",
                {
                    "namespace": "config-ns",
                    "config_path": "/etc/openlineage.yml",
                },
                {
                    "enabled": True,
                    "namespace": "config-ns",
                    "config_path": "/etc/openlineage.yml",
                },
                None,
            ),
            (
                "disabled",
                {"enabled": False},
                {"enabled": False},
                {"entry_group": "my-group"},
            ),
            (
                "explicit_overrides",
                {
                    "enabled": True,
                    "transport_type": "gcplineage",
                    "project_id": "ovr-proj",
                    "location": "asia-northeast1",
                },
                {
                    "enabled": True,
                    "transport_type": "gcplineage",
                    "project_id": "ovr-proj",
                    "location": "asia-northeast1",
                },
                None,
            ),
        ]
        for case_name, proto_kw, model_kw, kc_kw in cases:
            with self.subTest(case=case_name):
                spec_kw = {
                    "isolated": v1_protos.DbtIsolatedExecution(
                        custom_image_uri="us-docker.pkg.dev/proj/repo/dbt:1.0",
                        project_directory_path="dbt",
                    ),
                    "lineage": v1_protos.DbtLineageConfig(**proto_kw),
                }
                if kc_kw is not None:
                    spec_kw["knowledge_catalog"] = (
                        v1_protos.DbtKnowledgeCatalogConfig(**kc_kw)
                    )
                action = v1_protos.PipelineAction(
                    name=f"dbt-k8s-{case_name}",
                    framework=v1_protos.PipelineFramework(
                        dbt=v1_protos.DbtFrameworkSpec(**spec_kw)
                    ),
                )
                converted = self.converter._convert_pipeline_action(
                    action, self.defaults
                )
                self.assertEqual(
                    converted.lineage,
                    internal_actions.DbtLineageModel(**model_kw),
                )
                if kc_kw is not None:
                    self.assertTrue(
                        converted.knowledge_catalog.include_entry_links
                    )

    def test_convert_pipeline_action_dbt_airflow_worker_with_lineage_fails(
        self,
    ):
        """Tests enabled OpenLineage on airflow_worker raises ValueError."""
        dbt_action = v1_protos.PipelineAction(
            name="dbt-local-lineage",
            framework=v1_protos.PipelineFramework(
                dbt=v1_protos.DbtFrameworkSpec(
                    airflow_worker=v1_protos.DbtAirflowExecution(
                        project_directory_path="dbt/project",
                    ),
                    lineage=v1_protos.DbtLineageConfig(enabled=True),
                )
            ),
        )
        with self.assertRaisesRegex(
            ValueError,
            "OpenLineage \\('lineage'\\) is only supported when executing dbt in isolated mode",
        ):
            self.converter._convert_pipeline_action(dbt_action, self.defaults)

    def test_convert_pipeline_action_dbt_isolated_missing_runtime_fails(self):
        """Tests DBT isolated action without custom_image_uri raises ValueError."""
        dbt_action = v1_protos.PipelineAction(
            name="dbt-k8s-no-img",
            framework=v1_protos.PipelineFramework(
                dbt=v1_protos.DbtFrameworkSpec(
                    isolated=v1_protos.DbtIsolatedExecution(
                        project_directory_path="dbt/project",
                    ),
                )
            ),
        )
        with self.assertRaisesRegex(
            ValueError,
            "Isolated DBT execution requires 'custom_image_uri'",
        ):
            self.converter._convert_pipeline_action(dbt_action, self.defaults)

    def test_convert_pipeline_action_dbt_missing_execution_mode_fails(self):
        """Tests DBT action without airflow_worker or isolated raises ValueError."""
        dbt_action = v1_protos.PipelineAction(
            name="dbt-no-exec",
            framework=v1_protos.PipelineFramework(
                dbt=v1_protos.DbtFrameworkSpec()
            ),
        )
        with self.assertRaisesRegex(
            ValueError,
            "Unknown or missing DBT execution mode",
        ):
            self.converter._convert_pipeline_action(dbt_action, self.defaults)

    def test_convert_pipeline_action_dataform_local(self):
        """Tests conversion of a Dataform local execution action."""
        dataform_local_action = v1_protos.PipelineAction(
            name="dataform-local-task",
            params={"var1": "value1"},
            framework=v1_protos.PipelineFramework(
                dataform=v1_protos.DataformFrameworkSpec(
                    airflow_worker=v1_protos.DataformAirflowExecution(
                        project_directory_path="dataform/project"
                    )
                )
            ),
        )
        internal_df_local = self.converter._convert_pipeline_action(
            dataform_local_action, self.defaults
        )
        self.assertIsInstance(
            internal_df_local, internal_actions.DataformActionModel
        )
        self.assertEqual(internal_df_local.execution_mode, "local")
        self.assertEqual(
            internal_df_local.dataform_project_path,
            "gs://bucket/resolved/dataform/project",
        )
        self.assertEqual(internal_df_local.params, {"var1": "value1"})

    def test_convert_pipeline_action_dataform_service(self):
        """Tests conversion of a Dataform service execution action."""
        workflow_invocation_struct = struct_pb2.Struct()
        workflow_invocation_struct.update(
            {
                "compilationResult": "some-compilation-result",
                "invocationConfig": {"includedTags": ["daily"]},
            }
        )
        dataform_service_action = v1_protos.PipelineAction(
            name="dataform-service-task",
            framework=v1_protos.PipelineFramework(
                dataform=v1_protos.DataformFrameworkSpec(
                    dataform_service=v1_protos.DataformServiceExecution(
                        project_id="p",
                        location="r",
                        repository_id="repo",
                        workflow_invocation=workflow_invocation_struct,
                    )
                )
            ),
        )
        internal_df_service = self.converter._convert_pipeline_action(
            dataform_service_action, self.defaults
        )
        self.assertIsInstance(
            internal_df_service, internal_actions.DataformActionModel
        )
        self.assertEqual(internal_df_service.execution_mode, "service")
        self.assertEqual(
            internal_df_service.dataform_service_config.project_id, "p"
        )
        self.assertEqual(
            internal_df_service.dataform_service_config.region, "r"
        )
        self.assertEqual(
            internal_df_service.dataform_service_config.workflow_invocation,
            {
                "compilation_result": "some-compilation-result",
                "invocation_config": {"included_tags": ["daily"]},
            },
        )

    def test_convert_pipeline_action_dataform_service_with_defaults(self):
        """Tests conversion of a Dataform service action using defaults."""
        workflow_invocation_struct = struct_pb2.Struct()
        workflow_invocation_struct.update(
            {
                "compilationResult": "some-compilation-result",
                "invocationConfig": {"includedTags": ["daily"]},
            }
        )

        dataform_service_defaults = v1_protos.PipelineAction(
            name="dataform-service-task-defaults",
            framework=v1_protos.PipelineFramework(
                dataform=v1_protos.DataformFrameworkSpec(
                    dataform_service=v1_protos.DataformServiceExecution(
                        # No project_id or location, should use defaults
                        repository_id="repo",
                        workflow_invocation=workflow_invocation_struct,
                    )
                )
            ),
        )
        internal_df_service_defaults = self.converter._convert_pipeline_action(
            dataform_service_defaults, self.defaults
        )
        df_config = internal_df_service_defaults.dataform_service_config
        self.assertEqual(df_config.project_id, "default-project")
        self.assertEqual(df_config.region, "default-location")

    def test_convert_pipeline_action_dataform_service_params_validation(self):
        """Tests that params raises a ValueError for Dataform service."""
        workflow_invocation_struct = struct_pb2.Struct()
        workflow_invocation_struct.update(
            {
                "compilationResult": "some-compilation-result",
            }
        )

        dataform_service_invalid = v1_protos.PipelineAction(
            name="dataform-service-task-invalid",
            framework=v1_protos.PipelineFramework(
                dataform=v1_protos.DataformFrameworkSpec(
                    dataform_service=v1_protos.DataformServiceExecution(
                        repository_id="repo",
                        workflow_invocation=workflow_invocation_struct,
                    )
                )
            ),
            params={"some_param": "some_value"},
        )

        with self.assertRaisesRegex(
            ValueError,
            "not supported when executing Dataform using Dataform Service",
        ):
            self.converter._convert_pipeline_action(
                dataform_service_invalid, self.defaults
            )

    def test_convert_airflow_task_action(self):
        """Tests conversion of AirflowTaskAction."""
        from google.protobuf.struct_pb2 import Struct

        params_struct = Struct()
        params_struct.update({"bash_command": "echo hello"})
        action = v1_protos.AirflowTaskAction(
            name="my-airflow-task",
            depends_on=["task_a"],
            trigger_rule=v1_protos.TriggerRule.all_done,
            operator_class="airflow.operators.bash.BashOperator",
            params=params_struct,
            retry_policy=v1_protos.RetryPolicy(max_retries=3),
        )

        internal_model = self.converter._convert_airflow_task_action(
            action, self.defaults, {}
        )

        self.assertEqual(internal_model.name, "my-airflow-task")
        self.assertEqual(internal_model.type, "airflow_task")
        self.assertEqual(internal_model.depends_on, ["task_a"])
        self.assertEqual(internal_model.trigger_rule, "all_done")
        self.assertEqual(
            internal_model.operator_class, "airflow.operators.bash.BashOperator"
        )
        self.assertEqual(internal_model.params, {"bash_command": "echo hello"})
        self.assertEqual(internal_model.retry_policy.max_retries, 3)

    def test_convert_pipeline_action_unknown_framework(self):
        """Tests that an unknown pipeline framework raises a TypeError."""
        unknown_framework_action = v1_protos.PipelineAction(
            name="unknown-framework", framework=v1_protos.PipelineFramework()
        )
        with self.assertRaisesRegex(TypeError, "Unknown pipeline framework"):
            self.converter._convert_pipeline_action(
                unknown_framework_action, self.defaults
            )

    def test_get_labels(self):
        """Tests the _get_labels method."""
        tags1 = ["tag1", "job:my-job", "job:another:value"]
        expected1 = {
            "orchestration_pipeline": "true",
            "my-job": "true",
            "another": "value",
        }
        self.assertEqual(self.converter._get_labels(tags1), expected1)

        tags2 = ["no-job-tags"]
        expected2 = {"orchestration_pipeline": "true"}
        self.assertEqual(self.converter._get_labels(tags2), expected2)

        tags3 = []
        expected3 = {"orchestration_pipeline": "true"}
        self.assertEqual(self.converter._get_labels(tags3), expected3)

    def test_convert_data_ingestion_action(self):
        """Tests conversion of a DataIngestion action."""
        data_ingestion_action = v1_protos.DataIngestionAction(
            name="test-dts",
            execution_timeout="600s",
            depends_on=["dep1"],
        )
        spec = data_ingestion_action.bigquery_dts
        spec.project_id = "proj"
        spec.location = "loc"
        spec.transfer_config_id = "config-123"
        spec.impersonation_chain.append("sa@impersonate.com")
        spec.requested_run_time = "2026-06-23T00:00:00Z"

        internal_dts = self.converter._convert_data_ingestion_action(
            data_ingestion_action, self.defaults, self.labels
        )

        self.assertIsInstance(
            internal_dts, internal_actions.DataIngestionActionModel
        )
        self.assertEqual(internal_dts.name, "test-dts")
        self.assertEqual(internal_dts.type, "data_ingestion")
        self.assertEqual(internal_dts.execution_timeout, "600s")
        self.assertEqual(internal_dts.depends_on, ["dep1"])
        self.assertEqual(internal_dts.config.project_id, "proj")
        self.assertEqual(internal_dts.config.location, "loc")
        self.assertEqual(internal_dts.config.transfer_config_id, "config-123")
        self.assertEqual(
            internal_dts.config.impersonation_chain, ["sa@impersonate.com"]
        )
        self.assertIsNone(internal_dts.config.runtime_params)
        self.assertEqual(
            internal_dts.config.requested_run_time, "2026-06-23T00:00:00Z"
        )
        self.assertIsNone(internal_dts.config.requested_time_range)
        self.assertEqual(internal_dts.labels, self.labels)

    def test_convert_data_ingestion_action_with_time_range(self):
        """Tests conversion of a DataIngestion action with requested_time_range."""
        data_ingestion_action = v1_protos.DataIngestionAction(
            name="test-dts-range",
        )
        spec = data_ingestion_action.bigquery_dts
        spec.transfer_config_id = "config-456"
        spec.requested_time_range.start_time = "2026-06-20T00:00:00Z"
        spec.requested_time_range.end_time = "2026-06-21T00:00:00Z"

        internal_dts = self.converter._convert_data_ingestion_action(
            data_ingestion_action, self.defaults, self.labels
        )

        self.assertIsNone(internal_dts.config.requested_run_time)
        self.assertEqual(
            internal_dts.config.requested_time_range,
            {
                "start_time": "2026-06-20T00:00:00Z",
                "end_time": "2026-06-21T00:00:00Z",
            },
        )

    def test_convert_data_ingestion_action_defaults(self):
        """Tests DataIngestion action conversion falling back to defaults."""
        data_ingestion_action = v1_protos.DataIngestionAction(
            name="test-dts-defaults",
        )
        spec = data_ingestion_action.bigquery_dts
        spec.transfer_config_id = "config-456"

        internal_dts = self.converter._convert_data_ingestion_action(
            data_ingestion_action, self.defaults, self.labels
        )

        self.assertEqual(internal_dts.config.project_id, "default-project")
        self.assertEqual(internal_dts.config.location, "default-location")
        self.assertIsNone(internal_dts.config.runtime_params)
        self.assertIsNone(internal_dts.config.impersonation_chain)

    def test_convert_data_ingestion_action_missing_transfer_config(self):
        """Tests that missing transfer_config raises ValueError."""
        data_ingestion_action = v1_protos.DataIngestionAction(
            name="test-missing",
        )
        # Populating an inner field sets the config oneof while leaving
        # transfer_config unset
        data_ingestion_action.bigquery_dts.impersonation_chain.append(
            "sa@test.com"
        )

        with self.assertRaises(ValueError):
            self.converter._convert_data_ingestion_action(
                data_ingestion_action, self.defaults, self.labels
            )

    def test_convert_data_ingestion_action_missing_config(self):
        """Tests that missing config type raises TypeError."""
        data_ingestion_action = v1_protos.DataIngestionAction(
            name="test-missing-config",
        )
        with self.assertRaisesRegex(
            TypeError, "Unknown DataIngestionAction config type: None"
        ):
            self.converter._convert_data_ingestion_action(
                data_ingestion_action, self.defaults, self.labels
            )

    def test_convert_data_ingestion_action_unknown_config(self):
        """Tests that unknown config type raises TypeError."""
        data_ingestion_action = MagicMock()
        data_ingestion_action.WhichOneof.return_value = "unknown_config"

        with self.assertRaises(TypeError):
            self.converter._convert_data_ingestion_action(
                data_ingestion_action, self.defaults, self.labels
            )

    def test_convert_ai_action_vertex_upload_model(self):
        """Tests converting AIAction with Vertex AI model_upload config."""
        ai_action = v1_protos.AIAction(
            name="test-vertex-upload",
            execution_timeout="300s",
            depends_on=["prev-task"],
            trigger_rule=v1_protos.TriggerRule.all_success,
        )
        spec = ai_action.agent_platform.model_upload
        spec.model_name = "transit_days_predictor"
        spec.description = "transit days model"
        spec.model_artifact_uri = "gs://bucket/model"
        spec.serving_container_image_uri = (
            "us-docker.pkg.dev/vertex-ai/prediction/sklearn-cpu.1-4:latest"
        )
        spec.impersonation_chain.append(
            "sa@custom-project.iam.gserviceaccount.com"
        )
        ai_action.agent_platform.project_id = "custom-project"
        ai_action.agent_platform.location = "us-central1"
        ai_action.labels["custom_key"] = "custom_value"

        internal_ai = self.converter._convert_ai_action(
            ai_action, self.defaults, self.labels
        )

        self.assertEqual(internal_ai.name, "test-vertex-upload")
        self.assertEqual(internal_ai.type, "ai")
        self.assertEqual(internal_ai.provider, "agent_platform")
        self.assertEqual(internal_ai.ai_action_type, "model_upload")
        self.assertEqual(internal_ai.execution_timeout, "300s")
        self.assertEqual(internal_ai.depends_on, ["prev-task"])
        self.assertEqual(internal_ai.trigger_rule, "all_success")
        expected_labels = dict(self.labels)
        expected_labels["custom_key"] = "custom_value"
        self.assertEqual(internal_ai.labels, expected_labels)
        config = internal_ai.config
        self.assertIsInstance(
            config, internal_actions.AgentPlatformModelUploadSpecModel
        )
        self.assertEqual(config.model_name, "transit_days_predictor")
        self.assertEqual(config.description, "transit days model")
        self.assertEqual(config.model_artifact_uri, "gs://bucket/model")
        self.assertEqual(
            config.serving_container_image_uri,
            "us-docker.pkg.dev/vertex-ai/prediction/sklearn-cpu.1-4:latest",
        )
        self.assertEqual(config.project_id, "custom-project")
        self.assertEqual(config.location, "us-central1")
        self.assertEqual(
            config.impersonation_chain,
            ["sa@custom-project.iam.gserviceaccount.com"],
        )

    def test_convert_ai_action_vertex_upload_model_defaults(self):
        """Tests converting AIAction with fallback to defaults for project and location."""
        ai_action = v1_protos.AIAction(
            name="test-vertex-defaults",
        )
        spec = ai_action.agent_platform.model_upload
        spec.model_name = "test_model"
        spec.model_artifact_uri = "gs://bucket/model"
        spec.serving_container_image_uri = "gcr.io/test/image"

        internal_ai = self.converter._convert_ai_action(
            ai_action, self.defaults, self.labels
        )

        self.assertEqual(internal_ai.config.project_id, "default-project")
        self.assertEqual(internal_ai.config.location, "default-location")
        self.assertEqual(
            internal_ai.config.serving_container_image_uri, "gcr.io/test/image"
        )
        self.assertIsNone(internal_ai.config.description)
        self.assertIsNone(internal_ai.config.impersonation_chain)

    def test_convert_ai_action_vertex_batch_inference(self):
        """Tests converting AIAction with Vertex AI batch_inference config."""
        ai_action = v1_protos.AIAction(
            name="test-vertex-batch-pred",
            execution_timeout="1200s",
            depends_on=["model-upload-task"],
            trigger_rule=v1_protos.TriggerRule.all_success,
        )
        spec = ai_action.agent_platform.batch_inference
        spec.job_display_name = "days_batch_pred"
        spec.model_name = "projects/123/locations/us-central1/models/456"
        spec.instances_format = "bigquery"
        spec.predictions_format = "bigquery"
        spec.bigquery_source = "bq://my-proj.mlops.test_data"
        spec.bigquery_destination_prefix = "bq://my-proj.mlops"
        ai_action.agent_platform.project_id = "custom-project"
        ai_action.agent_platform.location = "us-central1"
        spec.impersonation_chain.append(
            "sa@custom-project.iam.gserviceaccount.com"
        )
        ai_action.labels["env"] = "staging"

        internal_ai = self.converter._convert_ai_action(
            ai_action, self.defaults, self.labels
        )

        self.assertEqual(internal_ai.name, "test-vertex-batch-pred")
        self.assertEqual(internal_ai.type, "ai")
        self.assertEqual(internal_ai.provider, "agent_platform")
        self.assertEqual(internal_ai.ai_action_type, "batch_inference")
        self.assertEqual(internal_ai.execution_timeout, "1200s")
        self.assertEqual(internal_ai.depends_on, ["model-upload-task"])
        self.assertEqual(internal_ai.trigger_rule, "all_success")
        expected_labels = dict(self.labels)
        expected_labels["env"] = "staging"
        self.assertEqual(internal_ai.labels, expected_labels)

        config = internal_ai.config
        self.assertIsInstance(
            config, internal_actions.AgentPlatformBatchInferenceSpecModel
        )
        self.assertEqual(config.job_display_name, "days_batch_pred")
        self.assertEqual(
            config.model_name, "projects/123/locations/us-central1/models/456"
        )
        self.assertEqual(config.instances_format, "bigquery")
        self.assertEqual(config.predictions_format, "bigquery")
        self.assertEqual(config.bigquery_source, "bq://my-proj.mlops.test_data")
        self.assertIsNone(config.gcs_source)
        self.assertEqual(
            config.bigquery_destination_prefix, "bq://my-proj.mlops"
        )
        self.assertIsNone(config.gcs_destination_prefix)
        self.assertEqual(config.project_id, "custom-project")
        self.assertEqual(config.location, "us-central1")
        self.assertEqual(
            config.impersonation_chain,
            ["sa@custom-project.iam.gserviceaccount.com"],
        )

    def test_convert_ai_action_vertex_batch_inference_defaults(self):
        """Tests converting batch_inference with fallback to defaults."""
        ai_action = v1_protos.AIAction(
            name="test-vertex-batch-defaults",
        )
        spec = ai_action.agent_platform.batch_inference
        spec.job_display_name = "test-job"
        spec.model_name = "models/123"

        internal_ai = self.converter._convert_ai_action(
            ai_action, self.defaults, self.labels
        )

        self.assertEqual(internal_ai.config.project_id, "default-project")
        self.assertEqual(internal_ai.config.location, "default-location")
        self.assertEqual(internal_ai.config.job_display_name, "test-job")
        self.assertEqual(internal_ai.config.model_name, "models/123")
        self.assertIsNone(internal_ai.config.instances_format)
        self.assertIsNone(internal_ai.config.predictions_format)
        self.assertIsNone(internal_ai.config.bigquery_source)
        self.assertIsNone(internal_ai.config.gcs_source)
        self.assertIsNone(internal_ai.config.bigquery_destination_prefix)
        self.assertIsNone(internal_ai.config.gcs_destination_prefix)
        self.assertIsNone(internal_ai.config.impersonation_chain)
        self.assertEqual(internal_ai.labels, self.labels)

    def test_convert_ai_action_unknown_provider(self):
        """Tests that an unknown provider type raises TypeError."""
        ai_action = MagicMock()
        ai_action.WhichOneof.return_value = "unknown_provider"

        with self.assertRaises(TypeError):
            self.converter._convert_ai_action(
                ai_action, self.defaults, self.labels
            )

    def test_convert_ai_action_unknown_agent_platform_type(self):
        """Tests that an unknown AgentPlatform type raises TypeError."""
        ai_action = MagicMock()
        ai_action.WhichOneof.return_value = "agent_platform"
        ai_action.agent_platform.WhichOneof.return_value = "unknown_type"

        with self.assertRaisesRegex(TypeError, "Unknown AgentPlatform type"):
            self.converter._convert_ai_action(
                ai_action, self.defaults, self.labels
            )

    def test_convert_action_dispatch_ai(self):
        """Tests that convert_action properly dispatches an AIAction."""
        v1_action = v1_protos.Action()
        v1_action.ai.name = "test-ai-dispatch"
        v1_action.ai.agent_platform.model_upload.model_name = "model1"
        v1_action.ai.agent_platform.model_upload.model_artifact_uri = "gs://b/m"
        v1_action.ai.agent_platform.model_upload.serving_container_image_uri = (
            "gcr.io/img"
        )

        internal_action = self.converter.convert_action(
            v1_action, self.defaults, self.labels
        )

        self.assertIsInstance(internal_action, internal_actions.AIActionModel)
        self.assertEqual(internal_action.name, "test-ai-dispatch")

    def test_convert_retry_policy_with_fixed_delay(self):
        """Tests converting a RetryPolicy with FixedDelayStrategy."""
        proto = v1_protos.RetryPolicy(
            max_retries=3,
            fixed_delay=v1_protos.FixedDelayStrategy(retry_delay="2m"),
        )
        model = self.converter._convert_retry_policy(proto)
        self.assertIsNotNone(model)
        self.assertEqual(model.max_retries, 3)
        self.assertIsNotNone(model.fixed_delay)
        self.assertEqual(model.fixed_delay.retry_delay, "2m")

    def test_convert_retry_policy_without_strategy(self):
        """Tests converting a RetryPolicy without any strategy set."""
        proto = v1_protos.RetryPolicy(
            max_retries=2,
        )
        model = self.converter._convert_retry_policy(proto)
        self.assertIsNotNone(model)
        self.assertEqual(model.max_retries, 2)
        self.assertIsNone(model.fixed_delay)

    def test_convert_retry_policy_none_or_empty(self):
        """Tests converting None or empty RetryPolicy returns None."""
        self.assertIsNone(self.converter._convert_retry_policy(None))
        self.assertIsNone(
            self.converter._convert_retry_policy(v1_protos.RetryPolicy())
        )

    def test_convert_retry_policy_with_exponential_backoff(self):
        """Tests converting a RetryPolicy with ExponentialBackoffStrategy."""
        proto = v1_protos.RetryPolicy(
            max_retries=4,
            exponential_backoff=v1_protos.ExponentialBackoffStrategy(
                initial_delay="15s",
                max_delay="10m",
                multiplier=1.5,
                randomize_jitter=True,
            ),
        )
        model = self.converter._convert_retry_policy(proto)
        self.assertIsNotNone(model)
        self.assertEqual(model.max_retries, 4)
        self.assertIsNone(model.fixed_delay)
        self.assertIsNotNone(model.exponential_backoff)
        self.assertEqual(model.exponential_backoff.initial_delay, "15s")
        self.assertEqual(model.exponential_backoff.max_delay, "10m")
        self.assertEqual(model.exponential_backoff.multiplier, 1.5)
        self.assertTrue(model.exponential_backoff.randomize_jitter)

    def test_convert_retry_policy_exponential_backoff_defaults(self):
        """Tests converting ExponentialBackoffStrategy defaults multiplier to 2.0."""
        proto = v1_protos.RetryPolicy(
            max_retries=3,
            exponential_backoff=v1_protos.ExponentialBackoffStrategy(
                initial_delay="10s",
            ),
        )
        model = self.converter._convert_retry_policy(proto)
        self.assertIsNotNone(model)
        self.assertIsNotNone(model.exponential_backoff)
        self.assertEqual(model.exponential_backoff.initial_delay, "10s")
        self.assertIsNone(model.exponential_backoff.max_delay)
        self.assertEqual(model.exponential_backoff.multiplier, 2.0)
        self.assertFalse(model.exponential_backoff.randomize_jitter)

    def test_convert_defaults_with_retry_policy(self):
        """Tests that defaults.retry_policy is converted."""
        pipeline_proto = v1_protos.OrchestrationPipeline(
            model_version="1.0",
            pipeline_id="test-retry-pipe",
            runner=v1_protos.PipelineRunner.airflow,
            defaults=v1_protos.Defaults(
                project_id="test-proj",
                location="us-central1",
                retry_policy=v1_protos.RetryPolicy(
                    max_retries=4,
                    fixed_delay=v1_protos.FixedDelayStrategy(retry_delay="10m"),
                ),
            ),
        )
        internal = self.converter.convert_to_internal_model(pipeline_proto)
        self.assertIsNotNone(internal.defaults.retryPolicy)
        self.assertEqual(internal.defaults.retryPolicy.max_retries, 4)
        self.assertEqual(
            internal.defaults.retryPolicy.fixed_delay.retry_delay, "10m"
        )
        self.assertIsNone(internal.defaults.executionConfigDefault)

    def test_convert_defaults_fallback_execution_config(self):
        """Tests backwards compatibility fallback from execution_config.retries."""
        pipeline_proto = v1_protos.OrchestrationPipeline(
            model_version="1.0",
            pipeline_id="test-fallback-pipe",
            runner=v1_protos.PipelineRunner.airflow,
            defaults=v1_protos.Defaults(
                project_id="test-proj",
                location="us-central1",
                execution_config=v1_protos.ExecutionConfig(retries=3),
            ),
        )
        internal = self.converter.convert_to_internal_model(pipeline_proto)
        self.assertIsNotNone(internal.defaults.retryPolicy)
        self.assertEqual(internal.defaults.retryPolicy.max_retries, 3)
        self.assertIsNotNone(internal.defaults.retryPolicy.fixed_delay)
        self.assertEqual(
            internal.defaults.retryPolicy.fixed_delay.retry_delay, "5m"
        )
        self.assertIsNone(internal.defaults.executionConfigDefault)

    def test_convert_defaults_no_retry_policy_defaults_to_zero(self):
        """Tests that when neither retry_policy nor execution_config is provided, defaults to max_retries=0."""
        pipeline_proto = v1_protos.OrchestrationPipeline(
            model_version="1.0",
            pipeline_id="test-zero-pipe",
            runner=v1_protos.PipelineRunner.airflow,
            defaults=v1_protos.Defaults(
                project_id="test-proj",
                location="us-central1",
            ),
        )
        internal = self.converter.convert_to_internal_model(pipeline_proto)
        self.assertIsNotNone(internal.defaults.retryPolicy)
        self.assertEqual(internal.defaults.retryPolicy.max_retries, 0)
        self.assertIsNone(internal.defaults.retryPolicy.fixed_delay)
        self.assertIsNone(internal.defaults.executionConfigDefault)

    def test_convert_action_with_retry_policy(self):
        """Tests that per-action retry_policy is properly converted."""
        action_proto = v1_protos.Action()
        action_proto.python.name = "retry-python"
        action_proto.python.main_file_path = "script.py"
        action_proto.python.python_callable = "main"
        action_proto.python.engine.local.SetInParent()
        action_proto.python.retry_policy.CopyFrom(
            v1_protos.RetryPolicy(
                max_retries=5,
                fixed_delay=v1_protos.FixedDelayStrategy(retry_delay="45s"),
            )
        )
        internal_action = self.converter.convert_action(
            action_proto, self.defaults, self.labels
        )
        self.assertIsNotNone(internal_action.retry_policy)
        self.assertEqual(internal_action.retry_policy.max_retries, 5)
        self.assertEqual(
            internal_action.retry_policy.fixed_delay.retry_delay, "45s"
        )

    def test_convert_defaults_both_retry_policy_and_execution_config_prefers_retry_policy(
        self,
    ):
        """Tests that retry_policy takes precedence when both retry_policy and execution_config are set."""
        pipeline_proto = v1_protos.OrchestrationPipeline(
            model_version="1.0",
            pipeline_id="test-both-pipe",
            runner=v1_protos.PipelineRunner.airflow,
            defaults=v1_protos.Defaults(
                project_id="test-proj",
                location="us-central1",
                execution_config=v1_protos.ExecutionConfig(retries=9),
                retry_policy=v1_protos.RetryPolicy(
                    max_retries=2,
                    fixed_delay=v1_protos.FixedDelayStrategy(retry_delay="1m"),
                ),
            ),
        )
        internal = self.converter.convert_to_internal_model(pipeline_proto)
        self.assertIsNotNone(internal.defaults.retryPolicy)
        self.assertEqual(internal.defaults.retryPolicy.max_retries, 2)
        self.assertEqual(
            internal.defaults.retryPolicy.fixed_delay.retry_delay, "1m"
        )
        self.assertIsNone(internal.defaults.executionConfigDefault)

    def test_convert_action_inherits_defaults_retry_policy_fixed_delay(self):
        """Tests that action inherits fixed_delay retry policy from defaults."""
        defaults = v1_protos.Defaults(
            project_id="test-project",
            location="us-central1",
            retry_policy=v1_protos.RetryPolicy(
                max_retries=3,
                fixed_delay=v1_protos.FixedDelayStrategy(retry_delay="10s"),
            ),
        )
        action_proto = v1_protos.Action()
        action_proto.python.name = "default-retry-python"
        action_proto.python.main_file_path = "script.py"
        action_proto.python.python_callable = "main"
        action_proto.python.engine.local.SetInParent()

        internal_action = self.converter.convert_action(
            action_proto, defaults, self.labels
        )
        self.assertIsNotNone(internal_action.retry_policy)
        self.assertEqual(internal_action.retry_policy.max_retries, 3)
        self.assertEqual(
            internal_action.retry_policy.fixed_delay.retry_delay, "10s"
        )

    def test_convert_action_inherits_defaults_exponential_backoff(self):
        """Tests that action inherits exponential backoff from defaults."""
        defaults = v1_protos.Defaults(
            project_id="test-project",
            location="us-central1",
            retry_policy=v1_protos.RetryPolicy(
                max_retries=4,
                exponential_backoff=v1_protos.ExponentialBackoffStrategy(
                    initial_delay="2s",
                    max_delay="1m",
                    multiplier=1.5,
                    randomize_jitter=True,
                ),
            ),
        )
        action_proto = v1_protos.Action()
        action_proto.python.name = "eb-retry-python"
        action_proto.python.main_file_path = "script.py"
        action_proto.python.python_callable = "main"
        action_proto.python.engine.local.SetInParent()

        internal_action = self.converter.convert_action(
            action_proto, defaults, self.labels
        )
        self.assertIsNotNone(internal_action.retry_policy)
        self.assertEqual(internal_action.retry_policy.max_retries, 4)
        eb = internal_action.retry_policy.exponential_backoff
        self.assertIsNotNone(eb)
        self.assertEqual(eb.initial_delay, "2s")
        self.assertEqual(eb.max_delay, "1m")
        self.assertEqual(eb.multiplier, 1.5)
        self.assertTrue(eb.randomize_jitter)

    def test_convert_action_overrides_defaults_retry_policy(self):
        """Tests that action-level retry policy overrides pipeline defaults."""
        defaults = v1_protos.Defaults(
            project_id="test-project",
            location="us-central1",
            retry_policy=v1_protos.RetryPolicy(
                max_retries=2,
                fixed_delay=v1_protos.FixedDelayStrategy(retry_delay="1m"),
            ),
        )
        action_proto = v1_protos.Action()
        action_proto.python.name = "override-python"
        action_proto.python.main_file_path = "script.py"
        action_proto.python.python_callable = "main"
        action_proto.python.engine.local.SetInParent()
        action_proto.python.retry_policy.CopyFrom(
            v1_protos.RetryPolicy(
                max_retries=7,
                fixed_delay=v1_protos.FixedDelayStrategy(retry_delay="15s"),
            )
        )

        internal_action = self.converter.convert_action(
            action_proto, defaults, self.labels
        )
        self.assertIsNotNone(internal_action.retry_policy)
        self.assertEqual(internal_action.retry_policy.max_retries, 7)
        self.assertEqual(
            internal_action.retry_policy.fixed_delay.retry_delay, "15s"
        )

    def test_convert_action_inherits_defaults_execution_config(self):
        """Tests that action inherits deprecated execution_config retries."""
        defaults = v1_protos.Defaults(
            project_id="test-project",
            location="us-central1",
            execution_config=v1_protos.ExecutionConfig(retries=5),
        )
        action_proto = v1_protos.Action()
        action_proto.python.name = "exec-config-python"
        action_proto.python.main_file_path = "script.py"
        action_proto.python.python_callable = "main"
        action_proto.python.engine.local.SetInParent()

        internal_action = self.converter.convert_action(
            action_proto, defaults, self.labels
        )
        self.assertIsNotNone(internal_action.retry_policy)
        self.assertEqual(internal_action.retry_policy.max_retries, 5)
        self.assertEqual(
            internal_action.retry_policy.fixed_delay.retry_delay, "5m"
        )

    def test_convert_action_no_retry_policy_and_no_defaults(self):
        """Tests that action retry_policy is None when neither defines it."""
        defaults = v1_protos.Defaults(
            project_id="test-project",
            location="us-central1",
        )
        action_proto = v1_protos.Action()
        action_proto.python.name = "no-retry-python"
        action_proto.python.main_file_path = "script.py"
        action_proto.python.python_callable = "main"
        action_proto.python.engine.local.SetInParent()

        internal_action = self.converter.convert_action(
            action_proto, defaults, self.labels
        )
        self.assertIsNone(internal_action.retry_policy)

    def test_convert_to_internal_model_retry_policy_hierarchy(self):
        """Tests retry policy hierarchy in full pipeline conversion."""
        pipeline_proto = v1_protos.OrchestrationPipeline(
            model_version="1.0",
            pipeline_id="hierarchy-pipe",
            runner=v1_protos.PipelineRunner.airflow,
            defaults=v1_protos.Defaults(
                project_id="test-proj",
                location="us-central1",
                retry_policy=v1_protos.RetryPolicy(
                    max_retries=2,
                    fixed_delay=v1_protos.FixedDelayStrategy(retry_delay="30s"),
                ),
            ),
            actions=[
                v1_protos.Action(
                    python=v1_protos.PythonAction(
                        name="inheriting-task",
                        main_file_path="script1.py",
                        python_callable="main1",
                    )
                ),
                v1_protos.Action(
                    python=v1_protos.PythonAction(
                        name="overriding-task",
                        main_file_path="script2.py",
                        python_callable="main2",
                        retry_policy=v1_protos.RetryPolicy(
                            max_retries=6,
                            fixed_delay=v1_protos.FixedDelayStrategy(
                                retry_delay="5s"
                            ),
                        ),
                    )
                ),
            ],
        )
        internal = self.converter.convert_to_internal_model(pipeline_proto)
        self.assertEqual(len(internal.actions), 2)
        # First action inherits defaults
        self.assertIsNotNone(internal.actions[0].retry_policy)
        self.assertEqual(internal.actions[0].retry_policy.max_retries, 2)
        self.assertEqual(
            internal.actions[0].retry_policy.fixed_delay.retry_delay, "30s"
        )
        # Second action overrides defaults
        self.assertIsNotNone(internal.actions[1].retry_policy)
        self.assertEqual(internal.actions[1].retry_policy.max_retries, 6)
        self.assertEqual(
            internal.actions[1].retry_policy.fixed_delay.retry_delay, "5s"
        )


@pytest.fixture
def converter() -> ConverterV1ToInternal:
    """Returns a ConverterV1ToInternal instance with a mocked FileManager."""
    return ConverterV1ToInternal(file_manager=_create_mock_file_manager())


@pytest.fixture
def default_proto() -> v1_protos.Defaults:
    """Returns baseline Defaults proto for converter tests."""
    return v1_protos.Defaults(
        project_id="default-project",
        location="default-location",
    )


@pytest.fixture
def custom_job_struct() -> struct_pb2.Struct:
    """Returns a protobuf Struct for a Vertex AI CustomJob."""
    job_struct = struct_pb2.Struct()
    job_struct.update(
        {
            "displayName": "my_custom_training_job",
            "jobSpec": {
                "workerPoolSpecs": [
                    {
                        "machineSpec": {"machineType": "n1-standard-4"},
                        "replicaCount": 1,
                    }
                ]
            },
        }
    )
    return job_struct


def test_convert_ai_action_vertex_create_and_run_custom_job(
    converter, default_proto, custom_job_struct
):
    """Tests converting AIAction with Vertex AI create_and_run_custom_job."""
    labels = {"orchestration_pipeline": "true"}
    action_proto = v1_protos.Action(
        ai=v1_protos.AIAction(
            name="test-vertex-custom-job",
            depends_on=["upstream-task"],
            trigger_rule=v1_protos.TriggerRule.all_success,
            labels={"env": "prod"},
            agent_platform=v1_protos.AgentPlatform(
                project_id="custom-project",
                location="us-east1",
                create_and_run_custom_job=(
                    v1_protos.AgentPlatformCreateAndRunCustomJob(
                        custom_job=custom_job_struct,
                        execution_timeout="2h",
                        impersonation_chain=[
                            "sa-1@project.iam.gserviceaccount.com"
                        ],
                    )
                ),
            ),
        )
    )

    internal_ai = converter.convert_action(action_proto, default_proto, labels)

    assert isinstance(internal_ai, internal_actions.AIActionModel)
    assert internal_ai.name == "test-vertex-custom-job"
    assert internal_ai.type == "ai"
    assert internal_ai.provider == "agent_platform"
    assert internal_ai.ai_action_type == "create_and_run_custom_job"
    assert internal_ai.execution_timeout == "2h"
    assert internal_ai.depends_on == ["upstream-task"]
    assert internal_ai.trigger_rule == "all_success"
    assert internal_ai.labels == {
        "orchestration_pipeline": "true",
        "env": "prod",
    }
    assert isinstance(
        internal_ai.config,
        internal_actions.AgentPlatformCreateAndRunCustomJobSpecModel,
    )
    assert internal_ai.config.project_id == "custom-project"
    assert internal_ai.config.location == "us-east1"
    assert internal_ai.config.impersonation_chain == [
        "sa-1@project.iam.gserviceaccount.com"
    ]
    assert internal_ai.config.custom_job == {
        "display_name": "my_custom_training_job",
        "job_spec": {
            "worker_pool_specs": [
                {
                    "machine_spec": {"machine_type": "n1-standard-4"},
                    "replica_count": "1",
                }
            ]
        },
    }


def test_convert_ai_action_vertex_create_and_run_custom_job_defaults(
    converter, default_proto
):
    """Tests converting create_and_run_custom_job with fallback to defaults."""
    labels = {"orchestration_pipeline": "true"}
    custom_job_struct = struct_pb2.Struct()
    custom_job_struct.update({"displayName": "default_custom_job"})
    action_proto = v1_protos.Action(
        ai=v1_protos.AIAction(
            name="test-vertex-custom-job-defaults",
            execution_timeout="1h",
            agent_platform=v1_protos.AgentPlatform(
                create_and_run_custom_job=(
                    v1_protos.AgentPlatformCreateAndRunCustomJob(
                        custom_job=custom_job_struct,
                    )
                ),
            ),
        )
    )

    internal_ai = converter.convert_action(action_proto, default_proto, labels)

    assert isinstance(internal_ai, internal_actions.AIActionModel)
    assert isinstance(
        internal_ai.config,
        internal_actions.AgentPlatformCreateAndRunCustomJobSpecModel,
    )
    assert internal_ai.config.project_id == "default-project"
    assert internal_ai.config.location == "default-location"
    assert internal_ai.config.impersonation_chain is None
    assert internal_ai.execution_timeout == "1h"
    assert internal_ai.config.custom_job == {
        "display_name": "default_custom_job"
    }


def test_convert_to_internal_model_with_parameters_and_dynamic_bindings(
    converter,
):
    pipeline_proto = json_format.ParseDict(
        {
            "model_version": "1.0",
            "pipeline_id": "param-pipe",
            "runner": "airflow",
            "defaults": {"project_id": "", "location": "us-central1"},
            "dynamic_bindings": {"defaults.project_id": "parameters.proj"},
            "parameters": {
                "proj": {
                    "type": "string",
                    "default": "my-proj",
                    "description": "GCP project",
                },
                "retries": {"type": "number", "default": 3},
                "ratio": {"type": "number", "default": 1.5},
                "dry_run": {"type": "boolean", "default": False},
                "tags": {
                    "type": "array",
                    "default": ["a", 2, {"env": "prod"}],
                },
            },
            "actions": [
                {
                    "python": {
                        "name": "py_task",
                        "main_file_path": "script.py",
                        "python_callable": "run",
                        "run_if": "!parameters.dry_run",
                        "dynamic_bindings": {"execution_timeout": "'10m'"},
                    }
                }
            ],
        },
        v1_protos.OrchestrationPipeline(),
    )

    internal = converter.convert_to_internal_model(pipeline_proto)

    assert internal.dynamicBindings == {
        "defaults.project_id": "parameters.proj"
    }
    assert internal.parameters == {
        "proj": internal_pipeline.ParameterModel(
            type="string", default="my-proj", description="GCP project"
        ),
        "retries": internal_pipeline.ParameterModel(type="number", default=3),
        "ratio": internal_pipeline.ParameterModel(type="number", default=1.5),
        "dry_run": internal_pipeline.ParameterModel(
            type="boolean", default=False
        ),
        "tags": internal_pipeline.ParameterModel(
            type="array", default=["a", 2, {"env": "prod"}]
        ),
    }
    assert internal.actions[0].run_if == "!parameters.dry_run"
    assert internal.actions[0].dynamic_bindings == {
        "execution_timeout": "'10m'"
    }


def test_convert_orchestration_pipeline_action_with_params_and_bindings(
    converter, default_proto
):
    action_proto = json_format.ParseDict(
        {
            "orchestration_pipeline": {
                "name": "trigger_child",
                "pipeline_id": "child_pipe",
                "wait_for_completion": True,
                "params": {"target_date": "2026-01-01", "limit": 50},
                "run_if": "true",
                "dynamic_bindings": {"params.target_date": "run.trigger_date"},
            }
        },
        v1_protos.Action(),
    )

    internal = converter.convert_action(action_proto, default_proto, {})

    assert isinstance(
        internal, internal_actions.OrchestrationPipelineActionModel
    )
    assert internal.params == {"target_date": "2026-01-01", "limit": 50.0}
    assert internal.run_if == "true"
    assert internal.dynamic_bindings == {
        "params.target_date": "run.trigger_date"
    }


def test_deferred_resource_profile_paths_skip_static_file_read(converter):
    gce_profile = json_format.ParseDict(
        {
            "path": "",
            "overrides": {"config": {"config_bucket": "override-bucket"}},
        },
        v1_protos.DataprocClusterResourceProfile(),
    )
    serverless_profile = json_format.ParseDict(
        {
            "external_config_path": "",
            "overrides": {"runtime_config": {"version": "2.1"}},
        },
        v1_protos.DataprocBatchResourceProfile(),
    )
    converter.file_manager.read.reset_mock()

    gce_config = converter._get_gce_cluster_config(gce_profile)
    serverless_config = converter._get_serverless_resource_profile(
        serverless_profile
    )

    converter.file_manager.read.assert_not_called()
    assert gce_config == {"config_bucket": "override-bucket"}
    assert serverless_config.runtime_config == {"version": "2.1"}
    merged_raw = converter._merge_proto(
        v1_protos.Defaults(project_id="a"), v1_protos.Defaults(location="b")
    )
    assert (merged_raw.project_id, merged_raw.location) == ("a", "b")


@pytest.mark.parametrize(
    ("action_name", "downstream_expr", "expected_fetch"),
    [
        ("bq_query", "outputs.bq_query.value.cnt > 0", True),
        ("bq_query", "outputs . bq_query . value > 0", True),
        ("bq_query", "has(outputs.bq_query.value)", True),
        ("bq-query", "outputs [ 'bq-query' ] . value.cnt > 0", True),
        ("bq_query", "outputs.bq_query.metadata.job_id != ''", False),
        ("bq_query", "'outputs.bq_query.value' != ''", False),
        ("bq_query", "", False),
    ],
)
def test_bq_sql_action_fetch_output_value_set_on_demand(
    converter, action_name, downstream_expr, expected_fetch
):
    pipeline_proto = v1_protos.OrchestrationPipeline(
        model_version="1.0",
        pipeline_id="bq-value-pipe",
        runner=v1_protos.PipelineRunner.airflow,
        defaults=v1_protos.Defaults(
            project_id="test-proj", location="us-central1"
        ),
        actions=[
            v1_protos.Action(
                sql=v1_protos.SqlAction(
                    name=action_name,
                    query=v1_protos.Query(inline="SELECT 1 AS cnt"),
                    engine=v1_protos.SqlEngine(
                        bigquery=v1_protos.BigQueryEngine()
                    ),
                )
            ),
            v1_protos.Action(
                python=v1_protos.PythonAction(
                    name="downstream",
                    depends_on=[action_name],
                    main_file_path="script.py",
                    python_callable="run",
                    run_if=downstream_expr,
                )
            ),
        ],
    )

    internal = converter.convert_to_internal_model(pipeline_proto)

    assert internal.actions[0].fetch_output_value is expected_fetch


def _make_pubsub_event_trigger_proto(
    parameters: dict[str, str] | None = None, **pubsub_kwargs
) -> v1_protos.Trigger:
    """Builds an EventTrigger proto with a single Pub/Sub event."""
    return v1_protos.Trigger(
        event_trigger=v1_protos.EventTrigger(
            events=[
                v1_protos.Event(
                    name="sales_order_received",
                    source=v1_protos.EventSource(
                        pubsub=v1_protos.PubSubTrigger(
                            subscription="sales-orders-sub", **pubsub_kwargs
                        )
                    ),
                )
            ],
            parameters=parameters,
        )
    )


def test_convert_event_trigger_applies_defaults_for_unset_fields(
    converter, default_proto
):
    """Tests that unset Pub/Sub fields fall back to their defaults."""
    v1_trigger = _make_pubsub_event_trigger_proto()

    internal_trigger = converter.convert_trigger(v1_trigger, default_proto)

    assert internal_trigger == internal_triggers.EventTriggerModel(
        type="event_trigger",
        events=[
            internal_triggers.EventModel(
                name="sales_order_received",
                source=internal_triggers.PubSubTriggerModel(
                    subscription="sales-orders-sub",
                    project_id="default-project",
                    max_messages=1,
                    poke_interval="10s",
                    impersonation_chain=None,
                ),
            )
        ],
        parameters=None,
    )


def test_convert_event_trigger_keeps_explicit_fields_and_parameters(
    converter, default_proto
):
    """Tests that explicit Pub/Sub fields and parameters are preserved."""
    parameters = {
        "region": "${ events.sales_order_received.attributes.region }",
        "order_id": "${ events.sales_order_received.json.order_id }",
    }
    service_account = "sa@custom-project.iam.gserviceaccount.com"
    v1_trigger = _make_pubsub_event_trigger_proto(
        parameters=parameters,
        project_id="custom-project",
        max_messages=5,
        poke_interval="30s",
        impersonation_chain=[service_account],
    )

    internal_trigger = converter.convert_trigger(v1_trigger, default_proto)

    assert internal_trigger == internal_triggers.EventTriggerModel(
        type="event_trigger",
        events=[
            internal_triggers.EventModel(
                name="sales_order_received",
                source=internal_triggers.PubSubTriggerModel(
                    subscription="sales-orders-sub",
                    project_id="custom-project",
                    max_messages=5,
                    poke_interval="30s",
                    impersonation_chain=[service_account],
                ),
            )
        ],
        parameters=parameters,
    )


def test_convert_event_trigger_unset_source_raises_type_error(
    converter, default_proto
):
    """Tests that an event without a source type fails fast."""
    v1_trigger = v1_protos.Trigger(
        event_trigger=v1_protos.EventTrigger(
            events=[
                v1_protos.Event(
                    name="sales_order_received",
                    source=v1_protos.EventSource(),
                )
            ]
        )
    )

    with pytest.raises(TypeError, match="Unknown event source type: None"):
        converter.convert_trigger(v1_trigger, default_proto)


def test_convert_event_trigger_without_defaults_leaves_project_id_empty(
    converter,
):
    """Tests that `defaults=None` falls back to an empty `project_id`."""
    v1_trigger = _make_pubsub_event_trigger_proto()

    internal_trigger = converter.convert_trigger(v1_trigger)

    assert internal_trigger.events[0].source.project_id == ""


def test_convert_event_trigger_zero_max_messages_uses_default(
    converter, default_proto
):
    """Tests that a `max_messages` of 0, the same as unset, falls back to 1."""
    v1_trigger = _make_pubsub_event_trigger_proto()
    v1_trigger.event_trigger.events[0].source.pubsub.max_messages = 0

    internal_trigger = converter.convert_trigger(v1_trigger, default_proto)

    assert internal_trigger.events[0].source.max_messages == 1


def test_convert_to_internal_model_forwards_defaults_to_event_trigger(
    converter,
):
    """Tests that pipeline defaults reach the event trigger conversion."""
    pipeline_proto = json_format.ParseDict(
        {
            "model_version": "1.0",
            "pipeline_id": "event-pipe",
            "runner": "airflow",
            "defaults": {
                "project_id": "pipeline-project",
                "location": "us-central1",
            },
            "actions": [
                {
                    "python": {
                        "name": "py_task",
                        "main_file_path": "script.py",
                        "python_callable": "run",
                    }
                }
            ],
        },
        v1_protos.OrchestrationPipeline(),
    )
    pipeline_proto.triggers.append(_make_pubsub_event_trigger_proto())

    internal = converter.convert_to_internal_model(pipeline_proto)

    assert len(internal.triggers) == 1
    assert internal.triggers[0].events[0].source.project_id == (
        "pipeline-project"
    )


if __name__ == "__main__":
    unittest.main()
