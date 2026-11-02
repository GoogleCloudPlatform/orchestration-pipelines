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
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""Unit tests for the PipelineValidator."""

import re
import types
import unittest

import pytest
from google.protobuf import struct_pb2
from google.protobuf.descriptor import FieldDescriptor

from orchestration_pipelines_models.pipeline_v1_model.pipeline_validation import (
    PipelineValidator,
    parse_indexed_segment,
)
from orchestration_pipelines_models.pipeline_v1_model.protos.orchestration_pipeline_pb2 import (
    Action,
    AgentPlatform,
    AgentPlatformBatchInference,
    AgentPlatformCreateAndRunCustomJob,
    AgentPlatformModelUpload,
    AIAction,
    BigQueryDtsSpec,
    BigQueryEngine,
    ComputeResources,
    DataIngestionAction,
    DbtAirflowExecution,
    DbtFrameworkSpec,
    DbtIsolatedExecution,
    DbtKnowledgeCatalogConfig,
    DbtLineageConfig,
    Defaults,
    Event,
    EventSource,
    EventTrigger,
    ExecutionConfig,
    ExponentialBackoffStrategy,
    FixedDelayStrategy,
    LocalEngine,
    OrchestrationPipeline,
    Parameter,
    PipelineAction,
    PipelineFramework,
    PipelineRunner,
    PubSubTrigger,
    PysparkAction,
    PythonAction,
    PythonEngine,
    Query,
    RetryPolicy,
    ScheduleTrigger,
    SqlAction,
    SqlEngine,
    Trigger,
    TriggerRule,
)


class TestPipelineValidator(unittest.TestCase):
    """Test suite for the PipelineValidator."""

    def setUp(self):
        """Set up a baseline valid pipeline object for each test."""
        self.pipeline = OrchestrationPipeline(
            model_version="1.0",
            pipeline_id="valid-pipeline-id",
            runner=PipelineRunner.airflow,
            owner="valid-owner",
            defaults=Defaults(
                project_id="example-project",
                location="us-central1",
                execution_config=ExecutionConfig(retries=1),
            ),
            actions=[
                Action(
                    python=PythonAction(
                        name="valid-action-name",
                        main_file_path="/path/to/script.py",
                        python_callable="main",
                        engine=PythonEngine(local=LocalEngine()),
                    )
                )
            ],
        )

    def test_valid_pipeline_succeeds(self):
        """Tests that a valid pipeline passes validation."""
        try:
            PipelineValidator.validate(self.pipeline)
        except ValueError as e:
            self.fail(f"Validation failed unexpectedly: {e}")

    def test_is_required_string_fails(self):
        """Tests failure when a required string field is empty."""
        self.pipeline.pipeline_id = ""
        with self.assertRaisesRegex(
            ValueError,
            (
                "Error for field 'pipeline_id': field is required and cannot be "
                "an empty string."
            ),
        ):
            PipelineValidator.validate(self.pipeline)

    def test_is_required_message_fails(self):
        """Tests failure when a required message field is not set."""
        self.pipeline.ClearField("defaults")
        with self.assertRaisesRegex(
            ValueError, "Error for field 'defaults': field is required."
        ):
            PipelineValidator.validate(self.pipeline)

    def test_regex_fails(self):
        """Tests failure when a string field does not match its regex pattern."""
        self.pipeline.pipeline_id = "invalid!"
        with self.assertRaisesRegex(
            ValueError,
            "Error for field 'pipeline_id': value 'invalid!' does not match regex pattern",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_max_len_fails(self):
        """Tests failure when a string field exceeds its maximum length."""
        self.pipeline.pipeline_id = "a" * 65
        with self.assertRaisesRegex(
            ValueError,
            "Error for field 'pipeline_id': length must be at most 64, but is 65",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_min_value_fails(self):
        """Tests failure when a numeric field is below its minimum value."""
        self.pipeline.defaults.execution_config.retries = -1
        with self.assertRaisesRegex(
            ValueError,
            "Error for field 'defaults.execution_config.retries': value -1 must be at least 0",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_min_items_fails(self):
        """Tests failure when a repeated field has fewer items than required."""
        self.pipeline.ClearField("actions")
        with self.assertRaisesRegex(
            ValueError,
            "Error for field 'actions': must have at least 1 items, but has 0",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_disallow_zero_enum_fails(self):
        """Tests failure when an enum field has the disallowed zero value."""
        self.pipeline.runner = PipelineRunner.pipeline_runner_undefined
        with self.assertRaisesRegex(
            ValueError,
            "Error for field 'runner': must not be the default enum value",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_is_cron_expression_fails(self):
        """Tests failure for an invalid cron expression string."""
        trigger = Trigger(
            schedule=ScheduleTrigger(
                interval="not a cron", start_time="2025-01-01T00:00:00"
            )
        )
        self.pipeline.triggers.extend([trigger])
        with self.assertRaisesRegex(
            ValueError,
            (
                r"Error for field 'triggers\[0\].schedule.interval': "
                r".*Invalid CRON expression"
            ),
        ):
            PipelineValidator.validate(self.pipeline)

    def test_is_iso8601_timestamp_fails(self):
        """Tests failure for an invalid ISO 8601 timestamp string."""
        trigger = Trigger(
            schedule=ScheduleTrigger(
                interval="* * * * *", start_time="2025/01/01"
            )
        )
        self.pipeline.triggers.extend([trigger])
        with self.assertRaisesRegex(
            ValueError,
            (
                r"Error for field 'triggers\[0\].schedule.start_time': "
                r"Invalid isoformat string: '2025/01/01'"
            ),
        ):
            PipelineValidator.validate(self.pipeline)

    def test_schedule_trigger_start_time_rejects_timezone_suffix(self):
        """Tests ScheduleTrigger.start_time rejects trailing 'Z' and UTC offsets."""
        for bad_start_time in (
            "2025-01-01T00:00:00Z",
            "2025-01-01T00:00:00+00:00",
            "2025-01-01T00:00:00-05:00",
        ):
            with self.subTest(start_time=bad_start_time):
                self.pipeline.ClearField("triggers")
                trigger = Trigger(
                    schedule=ScheduleTrigger(
                        interval="* * * * *",
                        start_time=bad_start_time,
                        timezone="UTC",
                    )
                )
                self.pipeline.triggers.extend([trigger])
                with self.assertRaisesRegex(
                    ValueError,
                    r"Error for field 'triggers\[0\].schedule.start_time': "
                    r".*must not include a timezone suffix or offset",
                ):
                    PipelineValidator.validate(self.pipeline)

    def test_schedule_trigger_end_time_rejects_timezone_suffix(self):
        """Tests ScheduleTrigger.end_time rejects trailing 'Z' and UTC offsets."""
        for bad_end_time in (
            "2026-01-01T00:00:00Z",
            "2026-01-01T00:00:00+00:00",
        ):
            with self.subTest(end_time=bad_end_time):
                self.pipeline.ClearField("triggers")
                trigger = Trigger(
                    schedule=ScheduleTrigger(
                        interval="* * * * *",
                        start_time="2025-01-01T00:00:00",
                        end_time=bad_end_time,
                        timezone="UTC",
                    )
                )
                self.pipeline.triggers.extend([trigger])
                with self.assertRaisesRegex(
                    ValueError,
                    r"Error for field 'triggers\[0\].schedule.end_time': "
                    r".*must not include a timezone suffix or offset",
                ):
                    PipelineValidator.validate(self.pipeline)

    def test_schedule_trigger_naive_timestamps_succeed(self):
        """Tests ScheduleTrigger with naive start_time and end_time passes."""
        trigger = Trigger(
            schedule=ScheduleTrigger(
                interval="0 0 * * *",
                start_time="2025-10-01T00:00:00",
                end_time="2026-10-01T00:00:00",
                timezone="America/New_York",
            )
        )
        self.pipeline.triggers.extend([trigger])
        PipelineValidator.validate(self.pipeline)

    def test_bigquery_dts_timestamps_allow_z_suffix(self):
        """Tests BigQueryDtsSpec timestamps continue accepting trailing 'Z'."""
        self.pipeline.actions.extend(
            [
                Action(
                    data_ingestion=DataIngestionAction(
                        name="dts-range-action",
                        bigquery_dts=BigQueryDtsSpec(
                            transfer_config_id="cfg-1",
                            requested_time_range=BigQueryDtsSpec.TimeRange(
                                start_time="2026-06-23T00:00:00Z",
                                end_time="2026-06-23T01:00:00Z",
                            ),
                        ),
                    )
                ),
                Action(
                    data_ingestion=DataIngestionAction(
                        name="dts-run-action",
                        bigquery_dts=BigQueryDtsSpec(
                            transfer_config_id="cfg-2",
                            requested_run_time="2026-06-23T00:00:00Z",
                        ),
                    )
                ),
            ]
        )
        PipelineValidator.validate(self.pipeline)

    def test_is_iso8601_timestamp_start_time_trailing_quotes(self):
        """Tests descriptive error when start_time has mismatched trailing quotes."""
        trigger = Trigger(
            schedule=ScheduleTrigger(
                interval="* * * * *",
                start_time="2025-10-01T00:00:00\"'",  # trailing quotes
            )
        )
        self.pipeline.triggers.extend([trigger])
        with self.assertRaisesRegex(
            ValueError,
            (
                r"Error for field 'triggers\[0\].schedule.start_time': "
                r"mismatched quote boundaries\."
            ),
        ):
            PipelineValidator.validate(self.pipeline)

    def test_is_iso8601_timestamp_end_time_leading_quote(self):
        """Tests descriptive error when end_time has a mismatched leading quote."""
        trigger = Trigger(
            schedule=ScheduleTrigger(
                interval="* * * * *",
                start_time="2025-09-01T00:00:00",
                end_time='"2026-10-01T00:00:00',  # leading quote
            )
        )
        self.pipeline.triggers.extend([trigger])
        with self.assertRaisesRegex(
            ValueError,
            (
                r"Error for field 'triggers\[0\].schedule.end_time': "
                r"mismatched quote boundaries\."
            ),
        ):
            PipelineValidator.validate(self.pipeline)

    def test_is_cron_expression_trailing_quote(self):
        """Tests descriptive error when cron interval has a mismatched trailing quote."""
        trigger = Trigger(
            schedule=ScheduleTrigger(
                interval='* * * * *"', start_time="2025-01-01T00:00:00"
            )
        )
        self.pipeline.triggers.extend([trigger])
        with self.assertRaisesRegex(
            ValueError,
            (
                r"Error for field 'triggers\[0\].schedule.interval': "
                r"mismatched quote boundaries\."
            ),
        ):
            PipelineValidator.validate(self.pipeline)

    def test_iso8601_duration_leading_quote(self):
        """Tests descriptive error when duration has a mismatched leading quote."""
        self.pipeline.actions[0].python.execution_timeout = '"1h'
        with self.assertRaisesRegex(
            ValueError,
            (
                r"Error for field 'actions\[0\].python.execution_timeout': "
                r"mismatched quote boundaries\."
            ),
        ):
            PipelineValidator.validate(self.pipeline)

    def test_iana_timezone_leading_quote(self):
        """Tests descriptive error when timezone has a mismatched leading quote."""
        trigger = Trigger(
            schedule=ScheduleTrigger(
                interval="* * * * *",
                start_time="2025-01-01T00:00:00",
                timezone='"UTC',
            )
        )
        self.pipeline.triggers.extend([trigger])
        with self.assertRaisesRegex(
            ValueError,
            (
                r"Error for field 'triggers\[0\].schedule.timezone': "
                r"mismatched quote boundaries\."
            ),
        ):
            PipelineValidator.validate(self.pipeline)

    def test_duration_fails(self):
        """Tests failure for an invalid duration string."""
        self.pipeline.actions[0].python.execution_timeout = "10 minutes"
        with self.assertRaisesRegex(
            ValueError,
            r"Error for field 'actions\[0\].python.execution_timeout': Invalid duration format",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_is_iana_timezone_fails(self):
        """Tests failure for an invalid IANA timezone string."""
        trigger = Trigger(
            schedule=ScheduleTrigger(
                interval="* * * * *",
                start_time="2025-01-01T00:00:00",
                timezone="Mars/Olympus_Mons",
            )
        )
        self.pipeline.triggers.extend([trigger])
        with self.assertRaisesRegex(
            ValueError,
            (
                r"Error for field 'triggers\[0\].schedule.timezone': "
                r".*is not a valid timezone"
            ),
        ):
            PipelineValidator.validate(self.pipeline)

    def test_nested_message_validation_fails(self):
        """Tests that validation recurses into nested messages."""
        self.pipeline.defaults.execution_config.retries = -1
        with self.assertRaisesRegex(
            ValueError,
            "Error for field 'defaults.execution_config.retries': value -1 must be at least 0",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_repeated_message_validation_fails(self):
        """Tests that validation recurses into items in a repeated message field."""
        invalid_action = Action(
            pyspark=PysparkAction(
                name="invalid-pyspark",
                main_file_path="/path/to/job.py",
                # Missing required 'engine' field
            )
        )
        self.pipeline.actions.extend([invalid_action])
        with self.assertRaisesRegex(
            ValueError,
            r"Error for field 'actions\[1\].pyspark.engine': field is required",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_optional_empty_fields_succeed(self):
        """Tests that validation succeeds when optional fields are empty or unset."""
        self.pipeline.ClearField("description")
        self.pipeline.ClearField("tags")
        self.pipeline.ClearField("notifications")
        try:
            PipelineValidator.validate(self.pipeline)
        except ValueError as e:
            self.fail(
                f"Validation failed unexpectedly for optional empty fields: {e}"
            )

    def test_valid_duration_succeeds(self):
        """Tests that shorthand and ISO 8601 duration strings pass validation."""
        for valid_duration in ("1h 30m", "PT30M", "PT1H30M", "P1DT2H", "P2W"):
            with self.subTest(duration=valid_duration):
                self.pipeline.actions[
                    0
                ].python.execution_timeout = valid_duration
                try:
                    PipelineValidator.validate(self.pipeline)
                except ValueError as e:
                    self.fail(
                        "Validation failed unexpectedly for valid duration "
                        f"'{valid_duration}': {e}"
                    )

    def test_invalid_iso8601_duration_fails(self):
        """Tests that invalid ISO 8601 duration strings fail validation."""
        for bad_duration in ("PT", "P1M", "PT0S"):
            with self.subTest(duration=bad_duration):
                self.pipeline.actions[0].python.execution_timeout = bad_duration
                with self.assertRaisesRegex(
                    ValueError,
                    r"Error for field 'actions\[0\].python.execution_timeout':",
                ):
                    PipelineValidator.validate(self.pipeline)

    def test_invalid_map_key(self):
        """Tests failure when a map key does not match its regex pattern."""
        action = Action(
            sql=SqlAction(
                name="test-SQL",
                params={"": "value"},
                engine=SqlEngine(),
                query=Query(inline="SELECT 1 WHERE name='{{ params.name }}'"),
            )
        )
        self.pipeline.actions.extend([action])

        with self.assertRaisesRegex(
            ValueError,
            (
                r"Error for field 'actions\[1\]\.sql.params\.<>': "
                r"value '' does not match regex pattern .+"
            ),
        ):
            PipelineValidator.validate(self.pipeline)

    def test_invalid_map_value(self):
        """Tests failure when a map value does not match its regex pattern."""
        action = Action(
            sql=SqlAction(
                name="test-SQL",
                params={"name": "';"},
                engine=SqlEngine(),
                query=Query(inline="SELECT 1 WHERE name='{{ params.name }}'"),
            )
        )
        self.pipeline.actions.extend([action])

        with self.assertRaisesRegex(
            ValueError,
            (
                r"Error for field 'actions\[1\]\.sql.params\['name'\]': "
                r"value '';' does not match regex pattern .+"
            ),
        ):
            PipelineValidator.validate(self.pipeline)

    def test_duplicate_action_name_fails(self):
        """Tests failure when two actions have the same name."""
        duplicate_action = Action(
            python=PythonAction(
                name="valid-action-name",  # Same name as the one in setUp
                main_file_path="/path/to/another/script.py",
                python_callable="main",
                engine=PythonEngine(local=LocalEngine()),
            )
        )
        self.pipeline.actions.extend([duplicate_action])
        with self.assertRaisesRegex(
            ValueError,
            (
                r"Error for field 'actions\[1\].python.name': "
                r"Duplicate action name 'valid-action-name' found."
            ),
        ):
            PipelineValidator.validate(self.pipeline)

    def test_undefined_dependency_fails(self):
        """Tests failure when an action depends on a non-existent action."""
        self.pipeline.actions[0].python.depends_on.append("non-existent-action")
        with self.assertRaisesRegex(
            ValueError,
            (
                r"Error for field 'actions\[0\].python.depends_on': "
                r"Action 'valid-action-name' depends on undefined action "
                r"'non-existent-action'."
            ),
        ):
            PipelineValidator.validate(self.pipeline)

    def test_validation_success_when_no_cycle(self):
        """Tests success when pipeline has no circular flow."""
        action_2 = Action(
            python=PythonAction(
                name="valid-action-name-2",
                main_file_path="/path/to/script.py",
                python_callable="main",
                engine=PythonEngine(local=LocalEngine()),
                depends_on=[self.pipeline.actions[0].python.name],
            )
        )
        action_3 = Action(
            python=PythonAction(
                name="valid-action-name-3",
                main_file_path="/path/to/script.py",
                python_callable="main",
                engine=PythonEngine(local=LocalEngine()),
                depends_on=[action_2.python.name],
            )
        )
        self.pipeline.actions.append(action_2)
        self.pipeline.actions.append(action_3)

        caught_exception = None
        try:
            PipelineValidator.validate(self.pipeline)
        except ValueError as e:
            caught_exception = e

        self.assertIsNone(
            caught_exception, f"Validation raised {caught_exception}"
        )

    def test_validation_fails_when_cycle_exists(self):
        """Tests failure when actions have circular dependencies."""
        action_2 = Action(
            python=PythonAction(
                name="valid-action-name-2",
                main_file_path="/path/to/script.py",
                python_callable="main",
                engine=PythonEngine(local=LocalEngine()),
                depends_on=[self.pipeline.actions[0].python.name],
            )
        )
        action_3 = Action(
            python=PythonAction(
                name="valid-action-name-3",
                main_file_path="/path/to/script.py",
                python_callable="main",
                engine=PythonEngine(local=LocalEngine()),
                depends_on=[action_2.python.name],
            )
        )
        # add other actions and incorrect dependency
        self.pipeline.actions[0].python.depends_on.append(action_3.python.name)
        self.pipeline.actions.append(action_2)
        self.pipeline.actions.append(action_3)

        with self.assertRaisesRegex(
            ValueError,
            (r"Circular dependency detected: "),
        ):
            PipelineValidator.validate(self.pipeline)

    def test_valid_ai_action_succeeds(self):
        """Tests that a pipeline with a valid AI action passes validation."""
        ai_action = Action(
            ai=AIAction(
                name="upload-model",
                agent_platform=AgentPlatform(
                    model_upload=AgentPlatformModelUpload(
                        model_name="my-model",
                        model_artifact_uri="gs://bucket/model",
                        serving_container_image_uri="gcr.io/test/image:latest",
                    )
                ),
            )
        )
        self.pipeline.actions.append(ai_action)

        result = PipelineValidator.validate(self.pipeline)

        self.assertIsNone(result)

    def test_ai_action_missing_model_name_fails(self):
        """Tests that missing model_name in model_upload fails validation."""
        ai_action = Action(
            ai=AIAction(
                name="upload-model",
                agent_platform=AgentPlatform(
                    model_upload=AgentPlatformModelUpload(
                        model_name="",
                        model_artifact_uri="gs://bucket/model",
                        serving_container_image_uri="gcr.io/test/image:latest",
                    )
                ),
            )
        )
        self.pipeline.actions.append(ai_action)

        with self.assertRaises(ValueError) as cm:
            PipelineValidator.validate(self.pipeline)

        self.assertIn(
            "Error for field 'actions[1].ai.agent_platform.model_upload.model_name': "
            "field is required and cannot be an empty string.",
            str(cm.exception),
        )

    def test_ai_action_missing_artifact_uri_fails(self):
        """Tests that missing model_artifact_uri in model_upload fails validation."""
        ai_action = Action(
            ai=AIAction(
                name="upload-model",
                agent_platform=AgentPlatform(
                    model_upload=AgentPlatformModelUpload(
                        model_name="my-model",
                        model_artifact_uri="",
                        serving_container_image_uri="gcr.io/test/image:latest",
                    )
                ),
            )
        )
        self.pipeline.actions.append(ai_action)

        with self.assertRaises(ValueError) as cm:
            PipelineValidator.validate(self.pipeline)

        self.assertIn(
            "Error for field 'actions[1].ai.agent_platform.model_upload.model_artifact_uri': "
            "field is required and cannot be an empty string.",
            str(cm.exception),
        )

    def test_ai_action_missing_serving_image_fails(self):
        """Tests that missing serving_container_image_uri in model_upload fails validation."""
        ai_action = Action(
            ai=AIAction(
                name="upload-model",
                agent_platform=AgentPlatform(
                    model_upload=AgentPlatformModelUpload(
                        model_name="my-model",
                        model_artifact_uri="gs://bucket/model",
                        serving_container_image_uri="",
                    )
                ),
            )
        )
        self.pipeline.actions.append(ai_action)

        with self.assertRaises(ValueError) as cm:
            PipelineValidator.validate(self.pipeline)

        self.assertIn(
            "Error for field 'actions[1].ai.agent_platform.model_upload.serving_container_image_uri': "
            "field is required and cannot be an empty string.",
            str(cm.exception),
        )

    def test_valid_ai_action_batch_inference_succeeds(self):
        """Tests that a pipeline with a valid batch inference AI action passes validation."""
        ai_action = Action(
            ai=AIAction(
                name="batch-prediction",
                agent_platform=AgentPlatform(
                    batch_inference=AgentPlatformBatchInference(
                        job_display_name="my-batch-job",
                        model_name="projects/p/locations/l/models/m",
                        instances_format="bigquery",
                        predictions_format="bigquery",
                        bigquery_source="bq://p.d.t",
                        bigquery_destination_prefix="bq://p.d",
                    )
                ),
            )
        )
        self.pipeline.actions.append(ai_action)
        try:
            PipelineValidator.validate(self.pipeline)
        except ValueError as e:
            self.fail(f"Validation failed unexpectedly: {e}")

    def test_ai_action_batch_inference_missing_job_display_name_fails(self):
        """Tests that missing job_display_name in batch_inference fails validation."""
        ai_action = Action(
            ai=AIAction(
                name="batch-prediction",
                agent_platform=AgentPlatform(
                    batch_inference=AgentPlatformBatchInference(
                        job_display_name="",
                        model_name="projects/p/locations/l/models/m",
                    )
                ),
            )
        )
        self.pipeline.actions.append(ai_action)
        with self.assertRaisesRegex(
            ValueError,
            "Error for field 'actions\\[1\\]\\.ai\\.agent_platform\\.batch_inference\\.job_display_name': "
            "field is required and cannot be an empty string.",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_ai_action_batch_inference_missing_model_name_fails(self):
        """Tests that missing model_name in batch_inference fails validation."""
        ai_action = Action(
            ai=AIAction(
                name="batch-prediction",
                agent_platform=AgentPlatform(
                    batch_inference=AgentPlatformBatchInference(
                        job_display_name="my-batch-job",
                        model_name="",
                    )
                ),
            )
        )
        self.pipeline.actions.append(ai_action)
        with self.assertRaisesRegex(
            ValueError,
            "Error for field 'actions\\[1\\]\\.ai\\.agent_platform\\.batch_inference\\.model_name': "
            "field is required and cannot be an empty string.",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_ai_action_invalid_name_fails(self):
        """Tests that invalid name in AIAction fails validation."""
        ai_action = Action(
            ai=AIAction(
                name="invalid name with spaces",
                agent_platform=AgentPlatform(
                    model_upload=AgentPlatformModelUpload(
                        model_name="my-model",
                        model_artifact_uri="gs://bucket/model",
                        serving_container_image_uri="gcr.io/test/image:latest",
                    )
                ),
            )
        )
        self.pipeline.actions.append(ai_action)

        with self.assertRaises(ValueError) as cm:
            PipelineValidator.validate(self.pipeline)

        self.assertIn(
            "Error for field 'actions[1].ai.name': value 'invalid name with spaces' does not match regex pattern",
            str(cm.exception),
        )

    def test_defaults_valid_retry_policy(self):
        """Tests that a valid retry policy in defaults passes validation."""
        self.pipeline.defaults.retry_policy.CopyFrom(
            RetryPolicy(
                max_retries=3,
                fixed_delay=FixedDelayStrategy(retry_delay="2m"),
            )
        )
        PipelineValidator.validate(self.pipeline)

    def test_defaults_retry_policy_negative_max_retries_fails(self):
        """Tests that negative max_retries in defaults retry policy fails validation."""
        self.pipeline.defaults.retry_policy.CopyFrom(
            RetryPolicy(
                max_retries=-1,
                fixed_delay=FixedDelayStrategy(retry_delay="2m"),
            )
        )
        with self.assertRaisesRegex(
            ValueError,
            "Error for field 'defaults\\.retry_policy\\.max_retries': value -1 must be at least 0\\.0\\.",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_defaults_retry_policy_invalid_duration_fails(self):
        """Tests that an invalid retry_delay duration in defaults fails validation."""
        self.pipeline.defaults.retry_policy.CopyFrom(
            RetryPolicy(
                max_retries=2,
                fixed_delay=FixedDelayStrategy(retry_delay="not-a-duration"),
            )
        )
        with self.assertRaisesRegex(
            ValueError,
            "Error for field 'defaults\\.retry_policy\\.fixed_delay\\.retry_delay': Invalid duration format",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_action_valid_retry_policy(self):
        """Tests that a valid retry policy on an action passes validation."""
        self.pipeline.actions[0].python.retry_policy.CopyFrom(
            RetryPolicy(
                max_retries=5,
                fixed_delay=FixedDelayStrategy(retry_delay="30s"),
            )
        )
        PipelineValidator.validate(self.pipeline)

    def test_action_retry_policy_negative_max_retries_fails(self):
        """Tests that negative max_retries on an action retry policy fails validation."""
        self.pipeline.actions[0].python.retry_policy.CopyFrom(
            RetryPolicy(
                max_retries=-2,
                fixed_delay=FixedDelayStrategy(retry_delay="10s"),
            )
        )
        with self.assertRaisesRegex(
            ValueError,
            "Error for field 'actions\\[0\\]\\.python\\.retry_policy\\.max_retries': value -2 must be at least 0\\.0\\.",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_defaults_retry_policy_missing_max_retries_fails(self):
        """Tests that omitting max_retries in RetryPolicy fails validation."""
        self.pipeline.defaults.retry_policy.CopyFrom(
            RetryPolicy(
                fixed_delay=FixedDelayStrategy(retry_delay="2m"),
            )
        )
        with self.assertRaisesRegex(
            ValueError,
            "Error for field 'defaults\\.retry_policy\\.max_retries': field is required\\.",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_defaults_retry_policy_zero_max_retries_passes(self):
        """Tests that explicitly setting max_retries=0 passes validation."""
        self.pipeline.defaults.retry_policy.CopyFrom(RetryPolicy(max_retries=0))
        PipelineValidator.validate(self.pipeline)

    def test_defaults_retry_policy_missing_retry_delay_fails(self):
        """Tests that omitting retry_delay in FixedDelayStrategy fails validation."""
        self.pipeline.defaults.retry_policy.CopyFrom(
            RetryPolicy(
                max_retries=3,
                fixed_delay=FixedDelayStrategy(),
            )
        )
        with self.assertRaisesRegex(
            ValueError,
            "Error for field 'defaults\\.retry_policy\\.fixed_delay\\.retry_delay': field is required and cannot be an empty string\\.",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_defaults_retry_policy_zero_duration_fails(self):
        """Tests that a zero retry_delay duration ('0s') fails validation."""
        self.pipeline.defaults.retry_policy.CopyFrom(
            RetryPolicy(
                max_retries=2,
                fixed_delay=FixedDelayStrategy(retry_delay="0s"),
            )
        )
        with self.assertRaisesRegex(
            ValueError,
            "Error for field 'defaults\\.retry_policy\\.fixed_delay\\.retry_delay': Invalid duration: '0s'\\. Duration must be strictly positive",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_defaults_deprecated_execution_config_emits_warning(self):
        """Tests that using deprecated execution_config emits a non-blocking DeprecationWarning."""
        import warnings

        self.pipeline.defaults.execution_config.retries = 2
        with warnings.catch_warnings(record=True) as recorded:
            warnings.simplefilter("always", DeprecationWarning)
            PipelineValidator.validate(self.pipeline)

        deprecation_messages = [
            str(w.message)
            for w in recorded
            if issubclass(w.category, DeprecationWarning)
        ]
        self.assertTrue(
            any(
                "defaults.execution_config" in msg and "deprecated" in msg
                for msg in deprecation_messages
            )
        )

    def test_action_valid_exponential_backoff(self):
        """Tests that a valid exponential backoff retry policy passes validation."""
        self.pipeline.actions[0].python.retry_policy.CopyFrom(
            RetryPolicy(
                max_retries=4,
                exponential_backoff=ExponentialBackoffStrategy(
                    initial_delay="15s",
                    max_delay="10m",
                    multiplier=2.0,
                    randomize_jitter=True,
                ),
            )
        )
        PipelineValidator.validate(self.pipeline)

    def test_action_exponential_backoff_missing_initial_delay_fails(self):
        """Tests that missing initial_delay in exponential backoff fails validation."""
        self.pipeline.actions[0].python.retry_policy.CopyFrom(
            RetryPolicy(
                max_retries=4,
                exponential_backoff=ExponentialBackoffStrategy(
                    max_delay="10m",
                ),
            )
        )
        with self.assertRaisesRegex(
            ValueError,
            "Error for field 'actions\\[0\\]\\.python\\.retry_policy\\.exponential_backoff\\.initial_delay': field is required",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_action_exponential_backoff_invalid_duration_fails(self):
        """Tests that invalid initial_delay in exponential backoff fails validation."""
        self.pipeline.actions[0].python.retry_policy.CopyFrom(
            RetryPolicy(
                max_retries=4,
                exponential_backoff=ExponentialBackoffStrategy(
                    initial_delay="invalid",
                ),
            )
        )
        with self.assertRaisesRegex(
            ValueError,
            "Error for field 'actions\\[0\\]\\.python\\.retry_policy\\.exponential_backoff\\.initial_delay': Invalid duration format",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_dbt_invocation_valid_commands_succeed(self):
        """Tests that all supported DBT invocation commands pass validation."""
        from orchestration_pipelines_models.pipeline_v1_model.protos.orchestration_pipeline_pb2 import (
            DbtAirflowExecution,
            DbtFrameworkSpec,
            DbtInvocation,
            PipelineAction,
            PipelineFramework,
        )

        valid_commands = [
            "build",
            "run",
            "test",
            "snapshot",
            "freshness",
            "source freshness",
            "seed",
            "compile",
            "deps",
        ]
        op_args = struct_pb2.Struct()
        op_args.update({"role": "reporter", "dry_run": False, "days": 7})
        invocations = [DbtInvocation(command=cmd) for cmd in valid_commands]
        invocations.extend(
            [
                DbtInvocation(
                    command="run-operation",
                    macro="grant_select",
                    args=op_args,
                ),
                DbtInvocation(
                    command="run-operation",
                    macro="dbt_utils.log_info",
                ),
            ]
        )
        self.pipeline.actions[0].CopyFrom(
            Action(
                pipeline=PipelineAction(
                    name="dbt-valid",
                    framework=PipelineFramework(
                        dbt=DbtFrameworkSpec(
                            airflow_worker=DbtAirflowExecution(
                                project_directory_path="dbt_project"
                            ),
                            invocations=invocations,
                        )
                    ),
                )
            )
        )
        PipelineValidator.validate(self.pipeline)

    def test_dbt_invocation_cross_field_constraints_fail(self):
        """Tests command-specific validation errors for DbtInvocation."""
        from orchestration_pipelines_models.pipeline_v1_model.protos.orchestration_pipeline_pb2 import (
            DbtAirflowExecution,
            DbtFrameworkSpec,
            DbtInvocation,
            PipelineAction,
            PipelineFramework,
        )

        empty_args = struct_pb2.Struct()
        cases = [
            (
                DbtInvocation(command="run-operation"),
                r"invocations\[0\]\.macro': 'macro' is required when command is 'run-operation'",
            ),
            (
                DbtInvocation(command="run-operation", macro="--bad-flag"),
                r"invocations\[0\]\.macro': value '--bad-flag' does not match regex pattern",
            ),
            (
                DbtInvocation(command="run", macro="grant_select"),
                r"invocations\[0\]\.macro': 'macro' is only supported when command is 'run-operation'",
            ),
            (
                DbtInvocation(command="run", args=empty_args),
                r"invocations\[0\]\.args': 'args' is only supported when command is 'run-operation'",
            ),
            (
                DbtInvocation(
                    command="run-operation",
                    macro="grant_select",
                    select=["model_1"],
                ),
                r"invocations\[0\]\.select': 'select' is not supported when command is 'run-operation'",
            ),
            (
                DbtInvocation(
                    command="run-operation",
                    macro="grant_select",
                    exclude=["model_1"],
                ),
                r"invocations\[0\]\.exclude': 'exclude' is not supported when command is 'run-operation'",
            ),
            (
                DbtInvocation(
                    command="run-operation",
                    macro="grant_select",
                    full_refresh=True,
                ),
                r"invocations\[0\]\.full_refresh': 'full_refresh' is not supported when command is 'run-operation'",
            ),
            (
                DbtInvocation(command="deps", select=["model_1"]),
                r"invocations\[0\]\.select': 'select' is not supported when command is 'deps'",
            ),
            (
                DbtInvocation(command="deps", exclude=["model_1"]),
                r"invocations\[0\]\.exclude': 'exclude' is not supported when command is 'deps'",
            ),
            (
                DbtInvocation(command="deps", full_refresh=True),
                r"invocations\[0\]\.full_refresh': 'full_refresh' is not supported when command is 'deps'",
            ),
            (
                DbtInvocation(command="deps", threads=2),
                r"invocations\[0\]\.threads': 'threads' is not supported when command is 'deps'",
            ),
            (
                DbtInvocation(command="freshness", full_refresh=True),
                r"invocations\[0\]\.full_refresh': 'full_refresh' is not supported when command is 'freshness'",
            ),
            (
                DbtInvocation(command="source freshness", full_refresh=True),
                r"invocations\[0\]\.full_refresh': 'full_refresh' is not supported when command is 'source freshness'",
            ),
            (
                DbtInvocation(command="test", full_refresh=True),
                r"invocations\[0\]\.full_refresh': 'full_refresh' is not supported when command is 'test'",
            ),
            (
                DbtInvocation(command="snapshot", full_refresh=True),
                r"invocations\[0\]\.full_refresh': 'full_refresh' is not supported when command is 'snapshot'",
            ),
        ]

        for inv, expected_pattern in cases:
            with self.subTest(inv=inv):
                self.pipeline.actions[0].CopyFrom(
                    Action(
                        pipeline=PipelineAction(
                            name="dbt-invalid-constraints",
                            framework=PipelineFramework(
                                dbt=DbtFrameworkSpec(
                                    airflow_worker=DbtAirflowExecution(
                                        project_directory_path="dbt_project"
                                    ),
                                    invocations=[inv],
                                )
                            ),
                        )
                    )
                )
                with self.assertRaisesRegex(ValueError, expected_pattern):
                    PipelineValidator.validate(self.pipeline)

    def test_dbt_invocation_invalid_command_fails(self):
        """Tests that an unsupported DBT invocation command fails validation."""
        from orchestration_pipelines_models.pipeline_v1_model.protos.orchestration_pipeline_pb2 import (
            DbtAirflowExecution,
            DbtFrameworkSpec,
            DbtInvocation,
            PipelineAction,
            PipelineFramework,
        )

        self.pipeline.actions[0].CopyFrom(
            Action(
                pipeline=PipelineAction(
                    name="dbt-invalid-cmd",
                    framework=PipelineFramework(
                        dbt=DbtFrameworkSpec(
                            airflow_worker=DbtAirflowExecution(
                                project_directory_path="dbt_project"
                            ),
                            invocations=[DbtInvocation(command="unsupported")],
                        )
                    ),
                )
            )
        )
        with self.assertRaisesRegex(
            ValueError,
            r"Error for field 'actions\[0\]\.pipeline\.framework\.dbt\.invocations\[0\]\.command': value 'unsupported' does not match regex pattern",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_dbt_invocation_negative_threads_fails(self):
        """Tests that negative threads on DbtInvocation fails validation."""
        from orchestration_pipelines_models.pipeline_v1_model.protos.orchestration_pipeline_pb2 import (
            DbtAirflowExecution,
            DbtFrameworkSpec,
            DbtInvocation,
            PipelineAction,
            PipelineFramework,
        )

        self.pipeline.actions[0].CopyFrom(
            Action(
                pipeline=PipelineAction(
                    name="dbt-negative-threads",
                    framework=PipelineFramework(
                        dbt=DbtFrameworkSpec(
                            airflow_worker=DbtAirflowExecution(
                                project_directory_path="dbt_project"
                            ),
                            invocations=[
                                DbtInvocation(command="run", threads=-1)
                            ],
                        )
                    ),
                )
            )
        )
        with self.assertRaisesRegex(
            ValueError,
            r"Error for field 'actions\[0\]\.pipeline\.framework\.dbt\.invocations\[0\]\.threads': value -1 must be at least 0",
        ):
            PipelineValidator.validate(self.pipeline)

    def test_dbt_deprecated_select_models_and_tags_emit_warning(self):
        """Tests that using deprecated select_models and tags emits DeprecationWarning."""
        import warnings

        from orchestration_pipelines_models.pipeline_v1_model.protos.orchestration_pipeline_pb2 import (
            DbtAirflowExecution,
            DbtFrameworkSpec,
            PipelineAction,
            PipelineFramework,
        )

        self.pipeline.actions[0].CopyFrom(
            Action(
                pipeline=PipelineAction(
                    name="dbt-legacy",
                    framework=PipelineFramework(
                        dbt=DbtFrameworkSpec(
                            airflow_worker=DbtAirflowExecution(
                                project_directory_path="dbt_project",
                                select_models=["model_1"],
                                tags=["tag_1"],
                            )
                        )
                    ),
                )
            )
        )
        with warnings.catch_warnings(record=True) as recorded:
            warnings.simplefilter("always", DeprecationWarning)
            PipelineValidator.validate(self.pipeline)

        deprecation_messages = [
            str(w.message)
            for w in recorded
            if issubclass(w.category, DeprecationWarning)
        ]
        self.assertTrue(
            any("select_models" in msg for msg in deprecation_messages)
        )
        self.assertTrue(any("tags" in msg for msg in deprecation_messages))


@pytest.fixture
def valid_pipeline_for_custom_job():
    """Provides a baseline valid OrchestrationPipeline for custom job tests."""
    return OrchestrationPipeline(
        model_version="1.0",
        pipeline_id="valid-pipeline-id",
        runner=PipelineRunner.airflow,
        owner="valid-owner",
        defaults=Defaults(
            project_id="test-project",
            location="us-central1",
        ),
        triggers=[
            Trigger(
                schedule=ScheduleTrigger(
                    interval="@daily",
                    start_time="2026-01-01T00:00:00",
                    timezone="UTC",
                )
            )
        ],
    )


@pytest.fixture
def custom_job_struct() -> struct_pb2.Struct:
    """Provides a minimal valid CustomJob protobuf Struct."""
    job_struct = struct_pb2.Struct()
    job_struct.update({"displayName": "my-custom-job"})
    return job_struct


def test_valid_ai_action_create_and_run_custom_job_succeeds(
    valid_pipeline_for_custom_job,
    custom_job_struct,
):
    """Tests that valid create_and_run_custom_job passes validation."""
    ai_action = Action(
        ai=AIAction(
            name="custom-job-action",
            agent_platform=AgentPlatform(
                create_and_run_custom_job=AgentPlatformCreateAndRunCustomJob(
                    custom_job=custom_job_struct,
                    execution_timeout="2h",
                )
            ),
        )
    )
    valid_pipeline_for_custom_job.actions.append(ai_action)

    PipelineValidator.validate(valid_pipeline_for_custom_job)


def test_ai_action_create_and_run_custom_job_invalid_execution_timeout_fails(
    valid_pipeline_for_custom_job,
    custom_job_struct,
):
    """Tests invalid execution_timeout in create_and_run_custom_job fails."""
    ai_action = Action(
        ai=AIAction(
            name="custom-job-action",
            agent_platform=AgentPlatform(
                create_and_run_custom_job=AgentPlatformCreateAndRunCustomJob(
                    custom_job=custom_job_struct,
                    execution_timeout="invalid-duration",
                )
            ),
        )
    )
    valid_pipeline_for_custom_job.actions.append(ai_action)

    expected_error = (
        r"Error for field 'actions\[0\]\.ai\.agent_platform"
        r"\.create_and_run_custom_job\.execution_timeout'"
    )
    with pytest.raises(ValueError, match=expected_error):
        PipelineValidator.validate(valid_pipeline_for_custom_job)


def test_ai_action_create_and_run_custom_job_missing_custom_job_fails(
    valid_pipeline_for_custom_job,
):
    """Tests that missing custom_job in create_and_run_custom_job fails."""
    ai_action = Action(
        ai=AIAction(
            name="custom-job-action",
            agent_platform=AgentPlatform(
                create_and_run_custom_job=AgentPlatformCreateAndRunCustomJob(
                    execution_timeout="2h",
                )
            ),
        )
    )
    valid_pipeline_for_custom_job.actions.append(ai_action)
    expected_error = (
        r"Error for field 'actions\[0\]\.ai\.agent_platform"
        r"\.create_and_run_custom_job\.custom_job': field is required\."
    )
    with pytest.raises(ValueError, match=expected_error):
        PipelineValidator.validate(valid_pipeline_for_custom_job)


@pytest.fixture
def base_pipeline():
    """Provides a minimal valid OrchestrationPipeline with two actions."""
    return OrchestrationPipeline(
        model_version="1.0",
        pipeline_id="valid-pipeline-id",
        runner=PipelineRunner.airflow,
        owner="valid-owner",
        parameters={
            "env": Parameter(
                type=Parameter.Type.string,
                default_value=struct_pb2.Value(string_value="prod"),
            )
        },
        defaults=Defaults(project_id="test-project", location="us-central1"),
        actions=[
            Action(
                python=PythonAction(
                    name="step_1",
                    main_file_path="step1.py",
                    python_callable="main",
                    engine=PythonEngine(local=LocalEngine()),
                )
            ),
            Action(
                python=PythonAction(
                    name="step_2",
                    depends_on=["step_1"],
                    main_file_path="step2.py",
                    python_callable="main",
                    engine=PythonEngine(local=LocalEngine()),
                )
            ),
        ],
    )


def _make_pubsub_event(name: str = "sales_order", **pubsub_kwargs) -> Event:
    """Builds an event backed by a Pub/Sub subscription."""
    pubsub_kwargs.setdefault("subscription", "sales-orders-sub")
    return Event(
        name=name, source=EventSource(pubsub=PubSubTrigger(**pubsub_kwargs))
    )


def _make_event_trigger(*events: Event, **event_trigger_kwargs) -> Trigger:
    """Builds an event trigger from the given events."""
    return Trigger(
        event_trigger=EventTrigger(events=list(events), **event_trigger_kwargs)
    )


def _make_pubsub_event_trigger(**event_kwargs) -> Trigger:
    """Builds an event trigger with a single Pub/Sub event."""
    return _make_event_trigger(_make_pubsub_event(**event_kwargs))


def _declare_string_parameters(
    pipeline: OrchestrationPipeline, *names: str
) -> None:
    """Declares top-level string parameters on the pipeline."""
    for name in names:
        pipeline.parameters[name].CopyFrom(
            Parameter(
                type=Parameter.Type.string,
                default_value=struct_pb2.Value(string_value=""),
            )
        )


@pytest.mark.parametrize("pubsub_kwargs", [{}, {"max_messages": 0}])
def test_pubsub_max_messages_unset_or_zero_is_valid(
    base_pipeline, pubsub_kwargs
):
    """Tests that an omitted or zero `max_messages` passes validation."""
    base_pipeline.triggers.append(_make_pubsub_event_trigger(**pubsub_kwargs))

    PipelineValidator.validate(base_pipeline)


def test_pubsub_max_messages_negative_fails(base_pipeline):
    """Tests that a negative `max_messages` is rejected."""
    base_pipeline.triggers.append(_make_pubsub_event_trigger(max_messages=-1))

    with pytest.raises(
        ValueError,
        match=(
            r"Error for field 'triggers\[0\]\.event_trigger\.events\[0\]"
            r"\.source\.pubsub\.max_messages': value -1 must be at least 0"
        ),
    ):
        PipelineValidator.validate(base_pipeline)


@pytest.mark.parametrize(
    ("param_name", "param_type", "default_value", "error_pattern"),
    [
        (
            "invalid-name",
            Parameter.Type.string,
            struct_pb2.Value(string_value="v"),
            r"Error for field 'parameters\['invalid-name'\]': invalid parameter name",
        ),
        (
            "param",
            Parameter.Type.type_undefined,
            struct_pb2.Value(string_value="v"),
            r"Error for field 'parameters\['param'\]\.type': must not be the default enum value",
        ),
        (
            "param",
            Parameter.Type.string,
            None,
            r"Error for field 'parameters\['param'\]\.default_value': field is required",
        ),
        (
            "param",
            Parameter.Type.string,
            struct_pb2.Value(null_value=struct_pb2.NULL_VALUE),
            r"Error for field 'parameters\['param'\]\.default_value': non-null default value is required",
        ),
        (
            "param",
            Parameter.Type.number,
            struct_pb2.Value(string_value="not-a-number"),
            r"default value kind 'string_value' does not match parameter type 'number'",
        ),
        (
            "param",
            Parameter.Type.array,
            struct_pb2.Value(
                list_value=struct_pb2.ListValue(
                    values=[struct_pb2.Value(null_value=struct_pb2.NULL_VALUE)]
                )
            ),
            r"array parameter defaults must contain only non-null primitive values",
        ),
    ],
)
def test_parameter_definitions_invalid(
    base_pipeline, param_name, param_type, default_value, error_pattern
):
    base_pipeline.parameters[param_name].CopyFrom(
        Parameter(type=param_type, default_value=default_value)
    )

    with pytest.raises(ValueError, match=error_pattern):
        PipelineValidator.validate(base_pipeline)


@pytest.mark.parametrize(
    ("root_bindings", "action_bindings", "error_pattern"),
    [
        (
            {"pipeline_id": "parameters.env"},
            {},
            "Error for field 'pipeline_id': field is not parameterizable",
        ),
        (
            {"actions[0].python.execution_timeout": "parameters.env"},
            {},
            "action-level binding .* must be defined in the action's own 'dynamic_bindings'",
        ),
        (
            {"triggers[0]": "parameters.env"},
            {},
            "Error for field 'triggers': field is not parameterizable",
        ),
        (
            {},
            {"main_file_path": "parameters.env"},
            r"Error for field 'actions\[0\]\.python\.main_file_path': field is not parameterizable",
        ),
        (
            {},
            {"engine": "parameters.env"},
            r"Error for field 'actions\[0\]\.python\.engine': field is not parameterizable",
        ),
        (
            {},
            {"labels[0]": "parameters.env"},
            r"Error for field 'actions\[0\]\.python\.dynamic_bindings': invalid field 'labels\[0\]'",
        ),
        (
            {"notifications.on_pipeline_failure.email[0]": "parameters.env"},
            {},
            r"Error for field 'notifications\.on_pipeline_failure\.email': individual list elements cannot be parameterized",
        ),
        (
            {},
            {"execution_timeout.sub": "parameters.env"},
            r"Error for field 'actions\[0\]\.python\.execution_timeout': primitive and repeated fields must be parameterized as a whole property",
        ),
        (
            {},
            {"unknown_field": "parameters.env"},
            r"Error for field 'actions\[0\]\.python\.dynamic_bindings': invalid field 'unknown_field'",
        ),
    ],
)
def test_dynamic_bindings_invalid_targets(
    base_pipeline, root_bindings, action_bindings, error_pattern
):
    base_pipeline.dynamic_bindings.update(root_bindings)
    base_pipeline.actions[0].python.dynamic_bindings.update(action_bindings)

    with pytest.raises(ValueError, match=error_pattern):
        PipelineValidator.validate(base_pipeline)


@pytest.mark.parametrize(
    ("overrides", "error_pattern"),
    [
        (
            {
                "root_bindings": {
                    "defaults.project_id": "outputs.step_1.value.proj"
                }
            },
            r"pipeline-level dynamic bindings cannot reference 'outputs\.\*'",
        ),
        (
            {"root_bindings": {"defaults.project_id": "run.unknown"}},
            "Invalid or unknown reference 'run.unknown'",
        ),
        (
            {"root_bindings": {"defaults.project_id": "parameters.missing"}},
            "references undefined parameter 'missing'",
        ),
        (
            {
                "step2_bindings": {
                    "execution_timeout": "outputs.non_existent.value.t"
                }
            },
            "references undefined action 'non_existent'",
        ),
        (
            {
                "step2_depends_on": [],
                "step2_bindings": {
                    "execution_timeout": "outputs.step_1.value.t"
                },
            },
            "references outputs of action 'step_1', which is not in 'depends_on'",
        ),
        (
            {
                "step1_run_if": "parameters.env == 'prod'",
                "step2_bindings": {
                    "execution_timeout": "outputs.step_1.value.t"
                },
            },
            r"Upstream action 'step_1' may be skipped; guard with 'has\(outputs\.step_1\.\.\.\)'",
        ),
        (
            {
                "step1_trigger_rule": TriggerRule.all_done,
                "step2_run_if": "outputs.step_1.value.ok",
            },
            r"Upstream action 'step_1' may be skipped; guard with 'has\(outputs\.step_1\.\.\.\)'",
        ),
    ],
)
def test_dynamic_bindings_and_run_if_expression_errors(
    base_pipeline, overrides, error_pattern
):
    base_pipeline.dynamic_bindings.update(overrides.get("root_bindings", {}))
    step1, step2 = (
        base_pipeline.actions[0].python,
        base_pipeline.actions[1].python,
    )
    step1.run_if = overrides.get("step1_run_if", "")
    step1.trigger_rule = overrides.get(
        "step1_trigger_rule", TriggerRule.trigger_rule_undefined
    )
    if "step2_depends_on" in overrides:
        del step2.depends_on[:]
        step2.depends_on.extend(overrides["step2_depends_on"])
    step2.dynamic_bindings.update(overrides.get("step2_bindings", {}))
    step2.run_if = overrides.get("step2_run_if", "")

    with pytest.raises(ValueError, match=error_pattern):
        PipelineValidator.validate(base_pipeline)


def test_dynamic_bindings_bypass_format_checks_and_allow_has_guard(
    base_pipeline,
):
    base_pipeline.defaults.project_id = ""
    base_pipeline.dynamic_bindings["defaults.project_id"] = "parameters.env"
    base_pipeline.actions[0].python.run_if = "parameters.env == 'prod'"
    base_pipeline.actions.append(
        Action(
            sql=SqlAction(
                name="step_3",
                depends_on=["step_1"],
                execution_timeout="",
                params={"dynamic_key": "", "static_key": "valid_val"},
                engine=SqlEngine(bigquery=BigQueryEngine()),
                query=Query(inline="SELECT 1"),
                dynamic_bindings={
                    "execution_timeout": "has(outputs.step_1.value) ? outputs.step_1.value.t : '10m'",
                    "params.dynamic_key": "run.trigger_date",
                },
            )
        )
    )

    PipelineValidator.validate(base_pipeline)


def _make_notebook_action(**kwargs):
    from orchestration_pipelines_models.pipeline_v1_model.protos.orchestration_pipeline_pb2 import (
        DataprocBatchResourceProfile,
        DataprocServerlessBatchEngine,
        NotebookAction,
        NotebookEngine,
    )

    return Action(
        notebook=NotebookAction(
            name="notebook_step",
            main_file_path="gs://example-bucket/analysis.ipynb",
            engine=NotebookEngine(
                dataproc_serverless=DataprocServerlessBatchEngine(
                    location="us-central1",
                    resource_profile=DataprocBatchResourceProfile(
                        inline=DataprocBatchResourceProfile.InlineConfig()
                    ),
                )
            ),
            **kwargs,
        )
    )


@pytest.mark.parametrize(
    "output_uri_prefix",
    [
        "",
        "gs://my-bucket",
        "gs://my-bucket/",
        "gs://my-bucket/notebooks/outputs",
        "gs://my-bucket/notebooks/outputs/",
    ],
)
def test_notebook_action_valid_output_uri_prefix_succeeds(
    base_pipeline, output_uri_prefix
):
    """Tests optional NotebookAction.output_uri_prefix accepts empty or valid gs:// URIs."""
    base_pipeline.actions.append(
        _make_notebook_action(output_uri_prefix=output_uri_prefix)
    )
    PipelineValidator.validate(base_pipeline)


@pytest.mark.parametrize(
    "output_uri_prefix",
    [
        "gs://",
        "gs:///",
        "gs:////",
        "gs:///outputs",
        "gs:// my-bucket",
        "gs://   ",
        "https://storage.googleapis.com/bucket/out",
        "/local/out",
        "bucket/out",
    ],
)
def test_notebook_action_invalid_output_uri_prefix_fails(
    base_pipeline, output_uri_prefix
):
    """Tests NotebookAction.output_uri_prefix rejects non-GCS and bucketless URIs."""
    base_pipeline.actions.append(
        _make_notebook_action(output_uri_prefix=output_uri_prefix)
    )
    with pytest.raises(
        ValueError,
        match=r"Error for field 'actions\[2\]\.notebook\.output_uri_prefix': .*does not match regex pattern '\^gs://\[\^/\\s\]\+\(/\.\*\)\?\$'",
    ):
        PipelineValidator.validate(base_pipeline)


def _make_dbt_kc_action(**kc_kwargs):
    from orchestration_pipelines_models.pipeline_v1_model.protos.orchestration_pipeline_pb2 import (
        DbtAirflowExecution,
        DbtFrameworkSpec,
        DbtKnowledgeCatalogConfig,
        PipelineAction,
        PipelineFramework,
    )

    return Action(
        pipeline=PipelineAction(
            name="dbt_kc_step",
            framework=PipelineFramework(
                dbt=DbtFrameworkSpec(
                    airflow_worker=DbtAirflowExecution(
                        project_directory_path="dbt_project",
                    ),
                    knowledge_catalog=DbtKnowledgeCatalogConfig(**kc_kwargs),
                )
            ),
        )
    )


@pytest.mark.parametrize(
    "kc_kwargs",
    [
        {"entry_group": "my-dbt-group"},
        {
            "entry_group": "my-dbt-entry-group-1",
            "location": "europe-west1",
            "project_id": "catalog-proj",
            "storage_uri": "gs://catalog-bucket/dbt-imports/",
            "aspects_only": True,
            "skip_bigquery_link": True,
            "include_entry_links": False,
            "async_mode": False,
        },
        {"entry_group": "a", "storage_uri": "gs://catalog-bucket"},
    ],
)
def test_dbt_knowledge_catalog_valid_configs_succeed(base_pipeline, kc_kwargs):
    """Tests valid DbtKnowledgeCatalogConfig configurations pass validation."""
    base_pipeline.actions.append(_make_dbt_kc_action(**kc_kwargs))
    PipelineValidator.validate(base_pipeline)


def test_dbt_knowledge_catalog_missing_entry_group_fails(base_pipeline):
    """Tests omitting required entry_group fails validation."""
    base_pipeline.actions.append(_make_dbt_kc_action())
    with pytest.raises(
        ValueError,
        match=r"Error for field 'actions\[2\]\.pipeline\.framework\.dbt\.knowledge_catalog\.entry_group'",
    ):
        PipelineValidator.validate(base_pipeline)


@pytest.mark.parametrize(
    "entry_group",
    [
        "InvalidUpper",
        "has_underscore",
        "-leading-hyphen",
        "trailing-hyphen-",
        "1starts-with-digit",
        "a" * 64,
    ],
)
def test_dbt_knowledge_catalog_invalid_entry_group_fails(
    base_pipeline, entry_group
):
    """Tests invalid Dataplex entry_group short IDs fail validation."""
    base_pipeline.actions.append(_make_dbt_kc_action(entry_group=entry_group))
    with pytest.raises(
        ValueError,
        match=r"Error for field 'actions\[2\]\.pipeline\.framework\.dbt\.knowledge_catalog\.entry_group'",
    ):
        PipelineValidator.validate(base_pipeline)


@pytest.mark.parametrize(
    "storage_uri",
    [
        "gs://",
        "gs:///",
        "gs:///path",
        "gs:// bad-bucket/path",
        "https://storage.googleapis.com/bucket/path",
        "/local/path",
    ],
)
def test_dbt_knowledge_catalog_invalid_storage_uri_fails(
    base_pipeline, storage_uri
):
    """Tests invalid storage_uri values fail validation."""
    base_pipeline.actions.append(
        _make_dbt_kc_action(entry_group="valid-group", storage_uri=storage_uri)
    )
    with pytest.raises(
        ValueError,
        match=r"Error for field 'actions\[2\]\.pipeline\.framework\.dbt\.knowledge_catalog\.storage_uri'",
    ):
        PipelineValidator.validate(base_pipeline)


@pytest.mark.parametrize(
    ("value", "pattern"),
    [
        ("safe_name\n", r"^[a-zA-Z0-9_-]+$"),
        ("safe.action\n", r"^[a-zA-Z0-9_.-]+$"),
        ("gs://bucket/path\n", r"^gs://.+$"),
        ("build\n", r"^(build|run|test)$"),
    ],
)
def test_validate_string_regex_rejects_trailing_newline(
    value: str,
    pattern: str,
) -> None:
    """Ensures fullmatch closes trailing-newline bypasses on anchored regexes."""
    with pytest.raises(ValueError, match="does not match regex pattern"):
        PipelineValidator._validate_string_regex(value, pattern, "test.field")


def test_validate_parameter_name_and_indexed_segment_reject_trailing_newline(
    base_pipeline: OrchestrationPipeline,
) -> None:
    """Ensures parameter names and indexed segments reject trailing newlines."""
    param = base_pipeline.parameters["safe_param\n"]
    param.type = Parameter.Type.string
    param.default_value.string_value = "ok"

    assert parse_indexed_segment("items[0]\n") is None
    with pytest.raises(ValueError, match="invalid parameter name"):
        PipelineValidator.validate(base_pipeline)


def test_notebook_action_parameterizable_output_uri_prefix(base_pipeline):
    """Tests NotebookAction.output_uri_prefix supports dynamic CEL bindings."""
    base_pipeline.actions.append(
        _make_notebook_action(
            output_uri_prefix="",
            depends_on=["step_1"],
            dynamic_bindings={
                "output_uri_prefix": (
                    "'gs://bkt-' + parameters.env + '/' + outputs.step_1.value.dir"
                )
            },
        )
    )
    PipelineValidator.validate(base_pipeline)

    base_pipeline.actions[-1].notebook.dynamic_bindings["output_uri_prefix"] = (
        "parameters.undefined_param"
    )
    with pytest.raises(
        ValueError,
        match=r"actions\[2\]\.notebook\.output_uri_prefix.*undefined parameter 'undefined_param'",
    ):
        PipelineValidator.validate(base_pipeline)


@pytest.mark.parametrize(
    ("field_name", "expected"),
    [
        ("actions", True),
        ("model_version", False),
    ],
)
def test_is_field_repeated_handles_runtime_descriptors(
    field_name: str,
    expected: bool,
) -> None:
    """Checks is_field_repeated on real protobuf message descriptors."""
    field = OrchestrationPipeline.DESCRIPTOR.fields_by_name[field_name]

    result = PipelineValidator.is_field_repeated(field)

    assert result is expected


@pytest.mark.parametrize(
    ("field_attrs", "expected"),
    [
        ({"is_repeated": True}, True),
        ({"is_repeated": False}, False),
        (
            {
                "is_repeated": False,
                "label": FieldDescriptor.LABEL_REPEATED,
            },
            False,
        ),
        ({"label": FieldDescriptor.LABEL_REPEATED}, True),
        ({"label": FieldDescriptor.LABEL_OPTIONAL}, False),
    ],
)
def test_is_field_repeated_supports_is_repeated_and_label(
    field_attrs: dict[str, object],
    expected: bool,
) -> None:
    """Checks is_repeated precedence and FieldDescriptor.label fallback."""
    field = types.SimpleNamespace(**field_attrs)

    result = PipelineValidator.is_field_repeated(field)

    assert result is expected


def _make_dbt_isolated_action(
    isolated_kwargs=None,
    lineage_kwargs=None,
    kc_kwargs=None,
    *,
    omit_runtime=False,
    use_airflow_worker=False,
):
    spec_kwargs = {}
    if use_airflow_worker:
        spec_kwargs["airflow_worker"] = DbtAirflowExecution(
            project_directory_path="dbt_project",
        )
    else:
        defaults = {
            "project_directory_path": "dbt_project",
        }
        if not omit_runtime:
            defaults["custom_image_uri"] = "us-docker.pkg.dev/proj/repo/dbt:1.0"
        if isolated_kwargs is not None:
            defaults.update(isolated_kwargs)
        spec_kwargs["isolated"] = DbtIsolatedExecution(**defaults)

    if lineage_kwargs is not None:
        spec_kwargs["lineage"] = DbtLineageConfig(**lineage_kwargs)
    if kc_kwargs is not None:
        spec_kwargs["knowledge_catalog"] = DbtKnowledgeCatalogConfig(
            **kc_kwargs
        )

    return Action(
        pipeline=PipelineAction(
            name="dbt_isolated_step",
            framework=PipelineFramework(dbt=DbtFrameworkSpec(**spec_kwargs)),
        )
    )


@pytest.mark.parametrize(
    ("isolated_kwargs", "lineage_kwargs", "kc_kwargs"),
    [
        ({}, None, None),
        (
            {"resources": {"cpu": "1", "memory": "2Gi"}},
            {},
            {"entry_group": "my-dbt-group"},
        ),
        ({"resources": {"cpu": "500m"}}, None, None),
        ({"resources": {"memory": "1024Mi"}}, None, None),
        (
            {
                "custom_image_uri": "my-reg.example.com:5000/org/dbt@sha256:abc123"
            },
            None,
            None,
        ),
        (
            {"custom_image_uri": "gcr.io/my-proj/dbt:{{ ds_nodash }}"},
            None,
            None,
        ),
        (
            {},
            {
                "enabled": True,
                "namespace": "prod-dbt",
                "transport_type": "gcplineage",
                "project_id": "p",
                "location": "eu",
            },
            {"entry_group": "my-dbt-group"},
        ),
        (
            {},
            {
                "transport_type": "http",
                "url": "https://m.example",
                "endpoint": "api/v1",
            },
            None,
        ),
        ({}, {"url": "http://localhost:5000"}, None),
        ({}, {"config_path": "/etc/openlineage/openlineage.yml"}, None),
        ({}, {"enabled": False, "transport_type": "http"}, None),
    ],
)
def test_dbt_isolated_and_lineage_valid_configs_succeed(
    base_pipeline, isolated_kwargs, lineage_kwargs, kc_kwargs
):
    """Tests valid DbtIsolatedExecution and DbtLineageConfig pass validation."""
    kwargs = dict(isolated_kwargs)
    if "resources" in kwargs:
        kwargs["resources"] = ComputeResources(**kwargs["resources"])
    base_pipeline.actions.append(
        _make_dbt_isolated_action(
            isolated_kwargs=kwargs,
            lineage_kwargs=lineage_kwargs,
            kc_kwargs=kc_kwargs,
        )
    )
    PipelineValidator.validate(base_pipeline)


@pytest.mark.parametrize(
    ("action_kwargs", "expected_field"),
    [
        ({"omit_runtime": True}, "isolated.runtime"),
        (
            {"isolated_kwargs": {"custom_image_uri": ""}},
            "isolated.custom_image_uri",
        ),
        (
            {"isolated_kwargs": {"custom_image_uri": "dbt:latest"}},
            "isolated.custom_image_uri",
        ),
        (
            {"isolated_kwargs": {"custom_image_uri": "invalid"}},
            "isolated.custom_image_uri",
        ),
        (
            {"isolated_kwargs": {"custom_image_uri": "localhost/dbt"}},
            "isolated.custom_image_uri",
        ),
        (
            {"isolated_kwargs": {"custom_image_uri": "gcr.io/"}},
            "isolated.custom_image_uri",
        ),
        (
            {"isolated_kwargs": {"custom_image_uri": "gcr.io/proj/img --bad"}},
            "isolated.custom_image_uri",
        ),
        (
            {
                "isolated_kwargs": {
                    "custom_image_uri": "gcr.io/my-proj/dbt:{{ ds\n }}"
                }
            },
            "isolated.custom_image_uri",
        ),
        (
            {
                "isolated_kwargs": {
                    "custom_image_uri": "gcr.io/my-proj/dbt:{bad"
                }
            },
            "isolated.custom_image_uri",
        ),
        (
            {"isolated_kwargs": {"project_directory_path": ""}},
            "isolated.project_directory_path",
        ),
        (
            {"isolated_kwargs": {"resources": ComputeResources(cpu="0")}},
            "isolated.resources.cpu",
        ),
        (
            {"isolated_kwargs": {"resources": ComputeResources(cpu="0m")}},
            "isolated.resources.cpu",
        ),
        (
            {"isolated_kwargs": {"resources": ComputeResources(cpu="-1")}},
            "isolated.resources.cpu",
        ),
        (
            {"isolated_kwargs": {"resources": ComputeResources(cpu="500M")}},
            "isolated.resources.cpu",
        ),
        (
            {"isolated_kwargs": {"resources": ComputeResources(cpu="2Gi")}},
            "isolated.resources.cpu",
        ),
        (
            {"isolated_kwargs": {"resources": ComputeResources(cpu="abc")}},
            "isolated.resources.cpu",
        ),
        (
            {"isolated_kwargs": {"resources": ComputeResources(memory="0")}},
            "isolated.resources.memory",
        ),
        (
            {"isolated_kwargs": {"resources": ComputeResources(memory="0Gi")}},
            "isolated.resources.memory",
        ),
        (
            {"isolated_kwargs": {"resources": ComputeResources(memory="-1Gi")}},
            "isolated.resources.memory",
        ),
        (
            {"isolated_kwargs": {"resources": ComputeResources(memory="2gb")}},
            "isolated.resources.memory",
        ),
        (
            {"isolated_kwargs": {"resources": ComputeResources(memory="512K")}},
            "isolated.resources.memory",
        ),
        (
            {"isolated_kwargs": {"resources": ComputeResources(memory="abc")}},
            "isolated.resources.memory",
        ),
    ],
    ids=[
        "missing_runtime",
        "empty_image",
        "image_no_registry",
        "image_bare_word",
        "image_localhost",
        "image_empty_path",
        "image_with_whitespace",
        "image_jinja_newline",
        "image_unmatched_brace",
        "missing_project_dir",
        "cpu_zero",
        "cpu_zero_m",
        "cpu_negative",
        "cpu_upper_M",
        "cpu_memory_unit",
        "cpu_alpha",
        "mem_zero",
        "mem_zero_gi",
        "mem_negative",
        "mem_lowercase_gb",
        "mem_upper_K",
        "mem_alpha",
    ],
)
def test_dbt_isolated_invalid_configs_fail(
    base_pipeline, action_kwargs, expected_field
):
    """Tests DbtIsolatedExecution validation rejects invalid configs."""
    base_pipeline.actions.append(_make_dbt_isolated_action(**action_kwargs))
    with pytest.raises(
        ValueError,
        match=(
            r"Error for field 'actions\[2\]\.pipeline\.framework\.dbt\."
            + re.escape(expected_field)
            + "'"
        ),
    ):
        PipelineValidator.validate(base_pipeline)


def test_dbt_lineage_disabled_on_airflow_worker_succeeds(base_pipeline):
    """Tests explicitly disabled lineage on airflow_worker passes validation."""
    base_pipeline.actions.append(
        _make_dbt_isolated_action(
            lineage_kwargs={"enabled": False}, use_airflow_worker=True
        )
    )
    PipelineValidator.validate(base_pipeline)


@pytest.mark.parametrize(
    ("lineage_kwargs", "use_worker", "match"),
    [
        (
            {},
            True,
            r"dbt\.lineage':.*only supported when executing dbt in isolated mode",
        ),
        ({"transport_type": "kafka"}, False, r"dbt\.lineage\.transport_type"),
        ({"url": "ftp://invalid.example.com"}, False, r"dbt\.lineage\.url"),
        ({"url": "https:///"}, False, r"dbt\.lineage\.url"),
        ({"url": "http://?foo"}, False, r"dbt\.lineage\.url"),
        ({"url": "https://u:p@m.example"}, False, r"dbt\.lineage\.url"),
        (
            {"transport_type": "http"},
            False,
            r"dbt\.lineage\.url.*required when transport_type is 'http'",
        ),
        (
            {
                "transport_type": "http",
                "url": "https://m.example",
                "project_id": "p",
            },
            False,
            r"dbt\.lineage\.project_id.*only supported when transport_type is 'gcplineage'",
        ),
        (
            {
                "transport_type": "http",
                "url": "https://m.example",
                "location": "us",
            },
            False,
            r"dbt\.lineage\.location.*only supported when transport_type is 'gcplineage'",
        ),
        (
            {"transport_type": "gcplineage", "url": "https://m.example"},
            False,
            r"dbt\.lineage\.url.*only supported when transport_type is 'http'",
        ),
        (
            {"transport_type": "gcplineage", "endpoint": "api/v1"},
            False,
            r"dbt\.lineage\.endpoint.*only supported when transport_type is 'http'",
        ),
        (
            {"config_path": "/etc/ol.yml", "transport_type": "gcplineage"},
            False,
            r"dbt\.lineage\.transport_type.*cannot be combined with 'config_path'",
        ),
        (
            {"config_path": "/etc/ol.yml", "url": "https://m.example"},
            False,
            r"dbt\.lineage\.url.*cannot be combined with 'config_path'",
        ),
    ],
    ids=[
        "worker",
        "bad_transport",
        "url_ftp",
        "url_empty",
        "url_query",
        "url_userinfo",
        "http_no_url",
        "http_proj",
        "http_loc",
        "gcp_url",
        "gcp_endpoint",
        "cfg_transport",
        "cfg_url",
    ],
)
def test_dbt_lineage_invalid_configs_fail(
    base_pipeline, lineage_kwargs, use_worker, match
):
    """Tests invalid DbtLineageConfig combinations fail validation."""
    base_pipeline.actions.append(
        _make_dbt_isolated_action(
            lineage_kwargs=lineage_kwargs, use_airflow_worker=use_worker
        )
    )
    with pytest.raises(ValueError, match=match):
        PipelineValidator.validate(base_pipeline)


def _make_dataform_pipeline_action(
    labels: dict[str, str], dynamic_bindings: dict[str, str] | None = None
):
    from orchestration_pipelines_models.pipeline_v1_model.protos.orchestration_pipeline_pb2 import (
        DataformAirflowExecution,
        DataformFrameworkSpec,
        PipelineAction,
        PipelineFramework,
    )

    return PipelineAction(
        name="dataform_step",
        labels=labels,
        dynamic_bindings=dynamic_bindings or {},
        framework=PipelineFramework(
            dataform=DataformFrameworkSpec(
                airflow_worker=DataformAirflowExecution(
                    project_directory_path="dataform_local"
                )
            )
        ),
    )


@pytest.mark.parametrize(
    ("labels", "expected_pattern"),
    [
        ({"": "prod"}, r"labels\.<>"),
        ({"bad key": "prod"}, r"labels\.<bad key>"),
        ({"env": ""}, r"labels\['env'\]"),
        ({"env": "prod'; id; '"}, r"labels\['env'\]"),
        ({"env": "prod|id"}, r"labels\['env'\]"),
        ({"env": "prod`id`"}, r"labels\['env'\]"),
        ({"env": "prod&id"}, r"labels\['env'\]"),
        ({"env": "prod\nid"}, r"labels\['env'\]"),
    ],
)
def test_pipeline_action_labels_rejects_invalid_entries(
    base_pipeline, labels: dict[str, str], expected_pattern: str
) -> None:
    """Tests PipelineAction.labels map_key_regex and map_value_regex."""
    base_pipeline.actions.append(
        Action(pipeline=_make_dataform_pipeline_action(labels))
    )
    with pytest.raises(ValueError, match=expected_pattern):
        PipelineValidator.validate(base_pipeline)


def test_pipeline_action_labels_allows_valid_jinja_and_validates_bound_path(
    base_pipeline,
) -> None:
    """Tests PipelineAction.labels allows Jinja and validates CEL-bound values."""
    action = _make_dataform_pipeline_action(
        {"env": "prod", "team": "{{ var.value.team }}", "dyn": ""},
        dynamic_bindings={"labels.dyn": "parameters.env"},
    )
    base_pipeline.actions.append(Action(pipeline=action))
    PipelineValidator.validate(base_pipeline)

    action.labels["dyn"] = "prod'; id"
    with pytest.raises(ValueError, match=r"labels\['dyn'\]"):
        PipelineValidator.validate_bound_path(action, "labels.dyn")

    action.labels["dyn"] = "staging"
    PipelineValidator.validate_bound_path(action, "labels.dyn")


@pytest.mark.parametrize(
    ("segment", "expected"),
    [
        ("items[0]", ("items", [0])),
        ("items[01]", ("items", [1])),
        ("items[999999999]", ("items", [999999999])),
        ("matrix[0][12]", ("matrix", [0, 12])),
    ],
    ids=[
        "single-index",
        "leading-zero-normalized",
        "nine-digit-max",
        "multi-dim-indices",
    ],
)
def test_parse_indexed_segment_parses_valid_indices(
    segment: str,
    expected: tuple[str, list[int]],
) -> None:
    """Verifies parse_indexed_segment parses bounded ASCII 1D/ND indices."""
    result = parse_indexed_segment(segment)

    assert result == expected


@pytest.mark.parametrize(
    "segment",
    [
        "items",
        "",
        "items[]",
        "items[-1]",
        "items[a]",
        "items[٠]",
        "items[9999999999]",
        f"items[{'9' * 4301}]",
        "items[0]\n",
        "[0]",
    ],
    ids=[
        "plain-no-brackets",
        "empty",
        "empty-brackets",
        "negative-index",
        "non-digit-index",
        "non-ascii-digit",
        "ten-digit-over-limit",
        "huge-index-over-int-max-str-digits",
        "trailing-newline",
        "missing-field-name",
    ],
)
def test_parse_indexed_segment_rejects_invalid_or_unindexed(
    segment: str,
) -> None:
    """Verifies parse_indexed_segment rejects unindexed or malformed syntax."""
    result = parse_indexed_segment(segment)

    assert result is None


def test_valid_event_trigger_and_parameters_succeeds(base_pipeline):
    """Tests that an event trigger with event parameters passes validation."""
    _declare_string_parameters(
        base_pipeline,
        "region",
        "order_id",
        "raw_data",
        "msg_id",
        "pub_time",
        "ord_key",
    )
    base_pipeline.triggers.append(
        _make_event_trigger(
            _make_pubsub_event(project_id="my-gcp-project"),
            parameters={
                "region": "${ events.sales_order.attributes.region }",
                "order_id": "${ events.sales_order.json.order_id }",
                "raw_data": "${ events.sales_order.data }",
                "msg_id": "${ events.sales_order.message_id }",
                "pub_time": "${ events.sales_order.publish_time }",
                "ord_key": "${ events.sales_order.ordering_key }",
            },
        )
    )
    base_pipeline.actions[0].python.dynamic_bindings["execution_timeout"] = (
        "parameters.region == 'us-central1' ? '10m' : '20m'"
    )

    PipelineValidator.validate(base_pipeline)


@pytest.mark.parametrize(
    ("make_trigger", "error_pattern"),
    [
        pytest.param(
            Trigger,
            r"': trigger type \('schedule' or 'event_trigger'\) must be "
            r"specified",
            id="no_trigger_type",
        ),
        pytest.param(
            _make_event_trigger,
            r"\.event_trigger\.events': must have at least 1 items, but has 0",
            id="no_events",
        ),
        pytest.param(
            lambda: _make_event_trigger(
                _make_pubsub_event("ev1"), _make_pubsub_event("ev2")
            ),
            r"\.event_trigger\.events': must have at most 1 item, but has 2",
            id="two_events",
        ),
        pytest.param(
            lambda: _make_pubsub_event_trigger(name="invalid-name"),
            r"\.event_trigger\.events\[0\]\.name': value 'invalid-name' does "
            r"not match regex pattern",
            id="invalid_event_name",
        ),
        pytest.param(
            lambda: _make_event_trigger(Event(name="valid_name")),
            r"\.event_trigger\.events\[0\]\.source': field is required",
            id="missing_source",
        ),
        pytest.param(
            lambda: _make_event_trigger(
                Event(name="valid_name", source=EventSource())
            ),
            r"\.event_trigger\.events\[0\]\.source': event source type "
            r"\('pubsub'\) must be specified",
            id="empty_source",
        ),
        pytest.param(
            lambda: _make_pubsub_event_trigger(subscription=""),
            r"\.event_trigger\.events\[0\]\.source\.pubsub\.subscription': "
            r"field is required",
            id="empty_subscription",
        ),
        pytest.param(
            lambda: _make_pubsub_event_trigger(poke_interval="not-a-duration"),
            r"\.event_trigger\.events\[0\]\.source\.pubsub\.poke_interval': "
            r"Invalid duration format",
            id="invalid_poke_interval",
        ),
        pytest.param(
            lambda: _make_event_trigger(
                _make_pubsub_event(),
                parameters={"bad-key": "${ events.sales_order.data }"},
            ),
            r"\.event_trigger\.parameters\.<bad-key>': value 'bad-key' does "
            r"not match regex pattern",
            id="invalid_parameter_name",
        ),
    ],
)
def test_event_trigger_validation_errors(
    base_pipeline, make_trigger, error_pattern
):
    """Tests that invalid event trigger definitions are rejected."""
    base_pipeline.triggers.append(make_trigger())

    with pytest.raises(
        ValueError, match=rf"Error for field 'triggers\[0\]{error_pattern}"
    ):
        PipelineValidator.validate(base_pipeline)


def _bind_action_field_to_event(pipeline: OrchestrationPipeline) -> None:
    """Binds a field of the first action to an `events.*` expression."""
    pipeline.actions[0].python.dynamic_bindings["execution_timeout"] = (
        "events.sales_order.data"
    )


def _bind_action_run_if_to_event(pipeline: OrchestrationPipeline) -> None:
    """Makes `run_if` of the first action read an `events.*` expression."""
    pipeline.actions[
        0
    ].python.run_if = "has(events.sales_order.attributes.region)"


def _bind_default_location_to_event(pipeline: OrchestrationPipeline) -> None:
    """Binds `defaults.location` to an `events.*` expression."""
    pipeline.defaults.location = ""
    pipeline.dynamic_bindings["defaults.location"] = "events.sales_order.data"


@pytest.mark.parametrize(
    ("reference_events", "field_path"),
    [
        pytest.param(
            _bind_action_field_to_event,
            r"actions\[0\]\.python\.execution_timeout",
            id="action_field",
        ),
        pytest.param(
            _bind_action_run_if_to_event,
            r"actions\[0\]\.python\.run_if",
            id="action_run_if",
        ),
        pytest.param(
            _bind_default_location_to_event,
            r"defaults\.location",
            id="pipeline_defaults",
        ),
    ],
)
def test_events_reference_outside_event_trigger_parameters_fails(
    base_pipeline, reference_events, field_path
):
    """Tests that `events.*` is rejected outside `event_trigger.parameters`."""
    base_pipeline.triggers.append(_make_pubsub_event_trigger())
    reference_events(base_pipeline)

    with pytest.raises(
        ValueError,
        match=(
            rf"Error for field '{field_path}': 'events\.\*' can only be "
            r"referenced in 'event_trigger\.parameters'"
        ),
    ):
        PipelineValidator.validate(base_pipeline)


def test_events_reference_without_event_trigger_fails(base_pipeline):
    """Tests that `events.*` is rejected when no event trigger is defined."""
    _bind_action_field_to_event(base_pipeline)

    with pytest.raises(
        ValueError,
        match=(
            r"Error for field 'actions\[0\]\.python\.execution_timeout': "
            r"'events\.\*' can only be referenced in "
            r"'event_trigger\.parameters'"
        ),
    ):
        PipelineValidator.validate(base_pipeline)


def _bind_default_project_id_to_parameter(
    pipeline: OrchestrationPipeline,
) -> None:
    """Binds `defaults.project_id` to a `parameters.*` expression."""
    pipeline.defaults.project_id = ""
    pipeline.dynamic_bindings["defaults.project_id"] = "parameters.env"


def test_pubsub_event_without_literal_project_id_fails(base_pipeline):
    """Tests that a Pub/Sub event needs a project ID known when parsing."""
    _bind_default_project_id_to_parameter(base_pipeline)
    base_pipeline.triggers.append(_make_pubsub_event_trigger())

    with pytest.raises(
        ValueError,
        match=(
            r"Error for field 'triggers\[0\]\.event_trigger\.events\[0\]"
            r"\.source\.pubsub\.project_id': field is required when "
            r"'defaults\.project_id' is not a literal value"
        ),
    ):
        PipelineValidator.validate(base_pipeline)


def test_pubsub_event_with_own_project_id_allows_dynamic_default(
    base_pipeline,
):
    """Tests that an event with its own project ID needs no literal default."""
    _bind_default_project_id_to_parameter(base_pipeline)
    base_pipeline.triggers.append(
        _make_pubsub_event_trigger(project_id="my-gcp-project")
    )

    PipelineValidator.validate(base_pipeline)


_EVENT_PARAMETERS_SCOPE_ERROR = (
    r"event trigger parameters can only reference 'events\.\*', not "
    r"'parameters\.\*', 'run\.\*' or 'outputs\.\*'"
)


@pytest.mark.parametrize(
    ("template", "error_pattern"),
    [
        pytest.param(
            "static_not_cel",
            r"value 'static_not_cel' must be a valid '\$\{ \.\.\. \}' CEL "
            r"expression",
            id="not_a_cel_expression",
        ),
        pytest.param(
            "prefix-${ events.sales_order.data }",
            r"Mid-string interpolation is not supported",
            id="mid_string_interpolation",
        ),
        pytest.param(
            "${ }",
            r"Empty CEL expression",
            id="empty_expression",
        ),
        pytest.param(
            "${ events.sales_order.unknown_field }",
            r"Invalid or unknown reference "
            r"'events\.sales_order\.unknown_field'",
            id="unknown_event_field",
        ),
        pytest.param(
            "${ events.other_event.data }",
            r"CEL expression references undefined event 'other_event'",
            id="undefined_event",
        ),
        pytest.param(
            "${ parameters.env }",
            _EVENT_PARAMETERS_SCOPE_ERROR,
            id="parameters_reference",
        ),
        pytest.param(
            "${ run.trigger_date }",
            _EVENT_PARAMETERS_SCOPE_ERROR,
            id="run_reference",
        ),
        pytest.param(
            "${ events.sales_order.data + run.id }",
            _EVENT_PARAMETERS_SCOPE_ERROR,
            id="run_reference_next_to_event",
        ),
        pytest.param(
            "${ outputs.step_1.value }",
            _EVENT_PARAMETERS_SCOPE_ERROR,
            id="outputs_reference",
        ),
    ],
)
def test_event_trigger_parameter_template_errors(
    base_pipeline, template, error_pattern
):
    """Tests that invalid `event_trigger.parameters` templates are rejected."""
    _declare_string_parameters(base_pipeline, "region")
    trigger = _make_pubsub_event_trigger()
    trigger.event_trigger.parameters["region"] = template
    base_pipeline.triggers.append(trigger)

    with pytest.raises(
        ValueError,
        match=(
            r"Error for field 'triggers\[0\]\.event_trigger\.parameters"
            rf"\['region'\]': {error_pattern}"
        ),
    ):
        PipelineValidator.validate(base_pipeline)


def test_event_trigger_parameter_not_declared_fails(base_pipeline):
    """Tests that an event parameter must be a declared pipeline parameter."""
    base_pipeline.triggers.append(
        _make_event_trigger(
            _make_pubsub_event(),
            parameters={"region": "${ events.sales_order.attributes.region }"},
        )
    )

    with pytest.raises(
        ValueError,
        match=(
            r"Error for field 'triggers\[0\]\.event_trigger\.parameters"
            r"\['region'\]': parameter 'region' is not declared in the "
            r"pipeline 'parameters'"
        ),
    ):
        PipelineValidator.validate(base_pipeline)


def _make_schedule_trigger() -> Trigger:
    """Builds a valid cron schedule trigger."""
    return Trigger(
        schedule=ScheduleTrigger(
            interval="0 9 * * *", start_time="2026-01-01T00:00:00"
        )
    )


@pytest.mark.parametrize(
    "make_triggers",
    [
        pytest.param(
            lambda: [
                _make_pubsub_event_trigger(),
                _make_pubsub_event_trigger(),
            ],
            id="two_event_triggers",
        ),
        pytest.param(
            lambda: [_make_pubsub_event_trigger(), _make_schedule_trigger()],
            id="event_then_schedule",
        ),
        pytest.param(
            lambda: [_make_schedule_trigger(), _make_pubsub_event_trigger()],
            id="schedule_then_event",
        ),
    ],
)
def test_event_trigger_combined_with_other_triggers_fails(
    base_pipeline, make_triggers
):
    """Tests that an event trigger must be the pipeline's only trigger."""
    base_pipeline.triggers.extend(make_triggers())

    with pytest.raises(
        ValueError,
        match=(
            r"Error for field 'triggers': combining an event_trigger with "
            r"other triggers is not yet supported"
        ),
    ):
        PipelineValidator.validate(base_pipeline)


def test_multiple_schedule_triggers_are_still_allowed(base_pipeline):
    """Tests that the combination rule only applies to event triggers."""
    base_pipeline.triggers.extend(
        [_make_schedule_trigger(), _make_schedule_trigger()]
    )

    PipelineValidator.validate(base_pipeline)


if __name__ == "__main__":
    unittest.main()
