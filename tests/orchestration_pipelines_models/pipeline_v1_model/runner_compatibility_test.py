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
"""Unit tests for pipeline runner compatibility rules and validation."""

from collections.abc import Callable
from typing import Any, NamedTuple

import pytest
from google.protobuf import (
    descriptor_pb2,
    descriptor_pool,
    message_factory,
    struct_pb2,
)
from google.protobuf.descriptor import FieldDescriptor
from google.protobuf.message import Message

from orchestration_pipelines_models.pipeline_v1_model import (
    orchestration_pipeline_builder,
)
from orchestration_pipelines_models.pipeline_v1_model.protos import (
    orchestration_pipeline_pb2,
    validation_pb2,
)
from orchestration_pipelines_models.pipeline_v1_model.runner_compatibility import (
    CompatibilityIssue,
    RunnerCompatibilityValidator,
    SupportRule,
    SupportRules,
    _BindingSegment,
    _is_dynamic_bindings_field,
    _iter_binding_steps,
)

MODE_BATCH = 1
MODE_DYNAMIC = 2
MODE_RUNNER_B_NATIVE = 3


class SyntheticSchema(NamedTuple):
    """Isolated synthetic protobuf message classes and enum constants."""

    root_cls: type[Any]
    parent_a_cls: type[Any]
    parent_b_cls: type[Any]
    shared_retry_cls: type[Any]
    mode_batch: int
    mode_dynamic: int
    mode_runner_b_only: int


def _add_supported_on(
    field_proto: descriptor_pb2.FieldDescriptorProto,
    entries: tuple[tuple[str, str], ...],
) -> None:
    """Attaches supported_on options to a synthetic FieldDescriptorProto."""
    for runner, min_version in entries:
        field_proto.options.Extensions[validation_pb2.supported_on].add(
            runner=runner, min_version=min_version
        )


def _add_enum_supported_on(
    enum_val_proto: descriptor_pb2.EnumValueDescriptorProto,
    entries: tuple[tuple[str, str], ...],
) -> None:
    """Attaches enum_value_supported_on options to an EnumValueDescriptorProto."""
    for runner, min_version in entries:
        enum_val_proto.options.Extensions[
            validation_pb2.enum_value_supported_on
        ].add(runner=runner, min_version=min_version)


def _add_field(
    msg_proto: descriptor_pb2.DescriptorProto,
    name: str,
    number: int,
    field_type: int,
    *,
    label: int = descriptor_pb2.FieldDescriptorProto.LABEL_OPTIONAL,
    type_name: str | None = None,
    supported_on: tuple[tuple[str, str], ...] = (),
) -> None:
    """Adds a field and optional supported_on entries to a DescriptorProto."""
    field_proto = msg_proto.field.add(
        name=name,
        number=number,
        label=label,
        type=field_type,
    )
    if type_name is not None:
        field_proto.type_name = type_name
    if supported_on:
        _add_supported_on(field_proto, supported_on)


def _add_map_field(
    msg_proto: descriptor_pb2.DescriptorProto,
    name: str,
    number: int,
    entry_name: str,
    key_type: int,
    value_type: int,
    *,
    value_type_name: str | None = None,
    supported_on: tuple[tuple[str, str], ...] = (),
) -> None:
    """Adds a map<K, V> field and nested map_entry message to a DescriptorProto."""
    entry = msg_proto.nested_type.add(name=entry_name)
    entry.options.map_entry = True
    _add_field(entry, "key", 1, key_type)
    _add_field(entry, "value", 2, value_type, type_name=value_type_name)
    _add_field(
        msg_proto,
        name,
        number,
        descriptor_pb2.FieldDescriptorProto.TYPE_MESSAGE,
        label=descriptor_pb2.FieldDescriptorProto.LABEL_REPEATED,
        type_name=f".compat_test.{msg_proto.name}.{entry_name}",
        supported_on=supported_on,
    )


@pytest.fixture(scope="module")
def synthetic_schema() -> SyntheticSchema:
    """Builds an isolated synthetic proto schema for compatibility tests."""
    fdp_field = descriptor_pb2.FieldDescriptorProto
    fdp = descriptor_pb2.FileDescriptorProto(
        name="runner_compatibility_synthetic_test.proto",
        package="compat_test",
        syntax="proto3",
    )

    mode_enum = fdp.enum_type.add(name="ExecutionMode")
    mode_enum.value.add(name="EXECUTION_MODE_UNSPECIFIED", number=0)
    mode_enum.value.add(name="BATCH", number=MODE_BATCH)
    dynamic_val = mode_enum.value.add(
        name="DYNAMIC_TASK_MAPPING", number=MODE_DYNAMIC
    )
    _add_enum_supported_on(dynamic_val, (("airflow", "3.0"),))
    runner_b_val = mode_enum.value.add(
        name="RUNNER_B_NATIVE", number=MODE_RUNNER_B_NATIVE
    )
    _add_enum_supported_on(runner_b_val, (("runner_b", ""),))

    shared_retry = fdp.message_type.add(name="SharedRetry")
    _add_field(shared_retry, "retries", 1, fdp_field.TYPE_INT32)
    _add_field(
        shared_retry,
        "jitter",
        2,
        fdp_field.TYPE_BOOL,
        supported_on=(("airflow", "3.0"),),
    )
    _add_field(
        shared_retry,
        "cross_runner_v3",
        3,
        fdp_field.TYPE_BOOL,
        supported_on=(("airflow", "3.0"), ("runner_b", "1.0")),
    )

    parent_a = fdp.message_type.add(name="ParentA")
    _add_field(parent_a, "label", 1, fdp_field.TYPE_STRING)
    _add_field(
        parent_a,
        "retry",
        2,
        fdp_field.TYPE_MESSAGE,
        type_name=".compat_test.SharedRetry",
    )
    _add_field(
        parent_a,
        "v3_flag",
        3,
        fdp_field.TYPE_STRING,
        supported_on=(("airflow", "3.0"),),
    )
    _add_field(
        parent_a,
        "mode",
        4,
        fdp_field.TYPE_ENUM,
        type_name=".compat_test.ExecutionMode",
    )
    _add_field(
        parent_a,
        "extra_modes",
        5,
        fdp_field.TYPE_ENUM,
        label=fdp_field.LABEL_REPEATED,
        type_name=".compat_test.ExecutionMode",
    )
    _add_map_field(
        parent_a,
        "mode_map",
        6,
        "ModeMapEntry",
        fdp_field.TYPE_STRING,
        fdp_field.TYPE_ENUM,
        value_type_name=".compat_test.ExecutionMode",
    )
    _add_map_field(
        parent_a,
        "named_retries",
        7,
        "NamedRetriesEntry",
        fdp_field.TYPE_STRING,
        fdp_field.TYPE_MESSAGE,
        value_type_name=".compat_test.SharedRetry",
    )
    _add_map_field(
        parent_a,
        "int_mode_map",
        8,
        "IntModeMapEntry",
        fdp_field.TYPE_INT32,
        fdp_field.TYPE_ENUM,
        value_type_name=".compat_test.ExecutionMode",
    )
    _add_map_field(
        parent_a,
        "dynamic_bindings",
        9,
        "DynamicBindingsEntry",
        fdp_field.TYPE_STRING,
        fdp_field.TYPE_STRING,
    )
    _add_map_field(
        parent_a,
        "int_retries",
        10,
        "IntRetriesEntry",
        fdp_field.TYPE_INT32,
        fdp_field.TYPE_MESSAGE,
        value_type_name=".compat_test.SharedRetry",
    )

    parent_b = fdp.message_type.add(name="ParentB")
    _add_field(parent_b, "label", 1, fdp_field.TYPE_STRING)
    _add_field(
        parent_b,
        "retry",
        2,
        fdp_field.TYPE_MESSAGE,
        type_name=".compat_test.SharedRetry",
    )
    _add_field(
        parent_b,
        "airflow_only_flag",
        3,
        fdp_field.TYPE_STRING,
        supported_on=(("airflow", "2.0"),),
    )
    _add_field(
        parent_b,
        "multi_entry_flag",
        4,
        fdp_field.TYPE_STRING,
        supported_on=(("airflow", "3.2"), ("airflow", "2.8")),
    )
    _add_field(
        parent_b,
        "mode",
        5,
        fdp_field.TYPE_ENUM,
        type_name=".compat_test.ExecutionMode",
    )
    _add_map_field(
        parent_b,
        "dynamic_bindings",
        6,
        "DynamicBindingsEntry",
        fdp_field.TYPE_STRING,
        fdp_field.TYPE_STRING,
        supported_on=(("runner_b", ""),),
    )

    root = fdp.message_type.add(name="Root")
    _add_field(
        root,
        "universal",
        1,
        fdp_field.TYPE_STRING,
        supported_on=(("airflow", ""), ("runner_b", "")),
    )
    _add_field(
        root,
        "airflow_only",
        2,
        fdp_field.TYPE_MESSAGE,
        type_name=".compat_test.ParentA",
        supported_on=(("airflow", "2.0"),),
    )
    _add_field(
        root,
        "multi_runner",
        3,
        fdp_field.TYPE_MESSAGE,
        type_name=".compat_test.ParentB",
        supported_on=(("airflow", "2.0"), ("runner_b", "")),
    )
    _add_field(
        root,
        "global_retries",
        4,
        fdp_field.TYPE_MESSAGE,
        label=fdp_field.LABEL_REPEATED,
        type_name=".compat_test.SharedRetry",
        supported_on=(("airflow", ""), ("runner_b", "")),
    )
    _add_map_field(
        root,
        "dynamic_bindings",
        5,
        "DynamicBindingsEntry",
        fdp_field.TYPE_STRING,
        fdp_field.TYPE_STRING,
        supported_on=(("airflow", ""), ("runner_b", "")),
    )
    _add_field(root, "untagged_field", 6, fdp_field.TYPE_STRING)
    _add_field(
        root,
        "untagged_submessage",
        7,
        fdp_field.TYPE_MESSAGE,
        type_name=".compat_test.SharedRetry",
    )
    _add_field(
        root,
        "untagged_mode",
        8,
        fdp_field.TYPE_ENUM,
        type_name=".compat_test.ExecutionMode",
    )
    _add_field(
        root,
        "v3_retries",
        9,
        fdp_field.TYPE_MESSAGE,
        label=fdp_field.LABEL_REPEATED,
        type_name=".compat_test.SharedRetry",
        supported_on=(("airflow", "3.0"),),
    )

    pool = descriptor_pool.DescriptorPool()
    file_desc = pool.Add(fdp)
    assert file_desc is not None
    return SyntheticSchema(
        root_cls=message_factory.GetMessageClass(
            file_desc.message_types_by_name["Root"]
        ),
        parent_a_cls=message_factory.GetMessageClass(
            file_desc.message_types_by_name["ParentA"]
        ),
        parent_b_cls=message_factory.GetMessageClass(
            file_desc.message_types_by_name["ParentB"]
        ),
        shared_retry_cls=message_factory.GetMessageClass(
            file_desc.message_types_by_name["SharedRetry"]
        ),
        mode_batch=MODE_BATCH,
        mode_dynamic=MODE_DYNAMIC,
        mode_runner_b_only=MODE_RUNNER_B_NATIVE,
    )


def build_baseline_pipeline() -> (
    orchestration_pipeline_pb2.OrchestrationPipeline
):
    """Builds a real OrchestrationPipeline using baseline Airflow 2.9 features."""
    task_params = struct_pb2.Struct()
    task_params.update({"env": "prod"})
    return orchestration_pipeline_pb2.OrchestrationPipeline(
        model_version="1.0",
        pipeline_id="sample_pipeline",
        runner=orchestration_pipeline_pb2.airflow,
        owner="data-eng",
        tags=["daily"],
        defaults=orchestration_pipeline_pb2.Defaults(
            project_id="my-project",
            location="us-central1",
            retry_policy=orchestration_pipeline_pb2.RetryPolicy(max_retries=2),
        ),
        triggers=[
            orchestration_pipeline_pb2.Trigger(
                schedule=orchestration_pipeline_pb2.ScheduleTrigger(
                    interval="0 0 * * *"
                )
            )
        ],
        actions=[
            orchestration_pipeline_pb2.Action(
                python=orchestration_pipeline_pb2.PythonAction(
                    name="py_step",
                    main_file_path="main.py",
                    engine=orchestration_pipeline_pb2.PythonEngine(
                        local=orchestration_pipeline_pb2.LocalEngine()
                    ),
                )
            ),
            orchestration_pipeline_pb2.Action(
                sql=orchestration_pipeline_pb2.SqlAction(
                    name="sql_step",
                    query=orchestration_pipeline_pb2.Query(inline="SELECT 1"),
                    engine=orchestration_pipeline_pb2.SqlEngine(
                        bigquery=orchestration_pipeline_pb2.BigQueryEngine()
                    ),
                    params={"env": "prod"},
                )
            ),
            orchestration_pipeline_pb2.Action(
                pipeline=orchestration_pipeline_pb2.PipelineAction(
                    name="dbt_step",
                    framework=orchestration_pipeline_pb2.PipelineFramework(
                        dbt=orchestration_pipeline_pb2.DbtFrameworkSpec(
                            airflow_worker=orchestration_pipeline_pb2.DbtAirflowExecution(
                                project_directory_path="dbt_proj"
                            )
                        )
                    ),
                )
            ),
            orchestration_pipeline_pb2.Action(
                ai=orchestration_pipeline_pb2.AIAction(
                    name="ai_upload",
                    agent_platform=orchestration_pipeline_pb2.AgentPlatform(
                        model_upload=orchestration_pipeline_pb2.AgentPlatformModelUpload(
                            model_name="m1",
                            model_artifact_uri="gs://bucket/model",
                        )
                    ),
                )
            ),
            orchestration_pipeline_pb2.Action(
                airflow_task=orchestration_pipeline_pb2.AirflowTaskAction(
                    name="custom_op",
                    operator_class="airflow.operators.empty.EmptyOperator",
                    params=task_params,
                )
            ),
        ],
    )


def test_support_rules_collection_protocol() -> None:
    """Verifies len, bool, and iteration order on SupportRules."""
    rule_a = SupportRule("airflow", "2.0")
    rule_b = SupportRule("runner_b")
    empty = SupportRules()
    populated = SupportRules((rule_a, rule_b))

    items = list(populated)

    assert not empty
    assert len(empty) == 0
    assert bool(populated) is True
    assert len(populated) == 2
    assert items == [rule_a, rule_b]


@pytest.mark.parametrize(
    ("inherited", "expected"),
    [
        (None, ("airflow", "runner_b")),
        (
            ("runner_b", "other"),
            ("runner_b",),
        ),
        (("other",), ()),
    ],
    ids=["unconstrained-deduped", "intersected", "disjoint-empty"],
)
def test_resolve_effective_runners_deduplicates_and_intersects(
    inherited: tuple[str, ...] | None,
    expected: tuple[str, ...],
) -> None:
    """Verifies resolve_effective_runners preserves order and narrows by ancestor."""
    rules = SupportRules(
        (
            SupportRule("airflow", "2.0"),
            SupportRule("runner_b"),
            SupportRule("airflow", "3.0"),
        )
    )

    effective = rules.resolve_effective_runners(inherited)

    assert effective == expected


@pytest.mark.parametrize(
    ("target", "expected"),
    [
        ("airflow", True),
        ("other_runner", False),
    ],
    ids=["supported", "unsupported"],
)
def test_supports_runner_matches_declared_entries(
    target: str, expected: bool
) -> None:
    """Verifies supports_runner checks presence of target runner."""
    rules = SupportRules((SupportRule("airflow"),))

    supported = rules.supports_runner(target)

    assert supported is expected


@pytest.mark.parametrize(
    ("entries", "expected"),
    [
        (
            (SupportRule("airflow", "2.11"),),
            "2.11",
        ),
        (
            (
                SupportRule("airflow", "3.2"),
                SupportRule("airflow", "2.8"),
            ),
            "2.8",
        ),
        (
            (
                SupportRule("airflow", "3.0"),
                SupportRule("airflow", None),
            ),
            None,
        ),
        (
            (SupportRule("runner_b", "1.0"),),
            None,
        ),
    ],
    ids=[
        "single-bounded",
        "multiple-bounded-uses-lowest",
        "unbounded-relaxes-bounded",
        "unmatched-runner-returns-none",
    ],
)
def test_required_min_version_applies_or_semantics(
    entries: tuple[SupportRule, ...],
    expected: str | None,
) -> None:
    """Verifies required_min_version combines matching runner entries with OR."""
    rules = SupportRules(entries)

    min_version = rules.required_min_version("airflow")

    assert min_version == expected


def test_support_rule_rejects_invalid_min_version() -> None:
    """Verifies SupportRule validates min_version string at construction."""
    with pytest.raises(ValueError, match="Invalid version string"):
        SupportRule("airflow", "not-a-version")


def test_from_enum_value_returns_none_when_only_unrelated_options_set() -> None:
    """Verifies from_enum_value returns None when options lack enum_value_supported_on."""
    fdp = descriptor_pb2.FileDescriptorProto(
        name="deprecated_enum_only.proto",
        package="rules_test",
        syntax="proto3",
    )
    enum_proto = fdp.enum_type.add(name="Status")
    enum_proto.value.add(name="STATUS_UNSPECIFIED", number=0)
    legacy = enum_proto.value.add(name="LEGACY", number=1)
    legacy.options.deprecated = True
    pool = descriptor_pool.DescriptorPool()
    file_desc = pool.Add(fdp)
    assert file_desc is not None
    enum_val = file_desc.enum_types_by_name["Status"].values_by_name["LEGACY"]

    extracted = SupportRules.from_enum_value(enum_val)

    assert enum_val.has_options
    assert extracted is None


def test_validate_does_not_mutate_descriptor_options_singletons(
    synthetic_schema: SyntheticSchema,
) -> None:
    """Verifies validation leaves upb FieldOptions and EnumValueOptions untouched."""
    pipeline = build_baseline_pipeline()
    unoptioned_field = (
        orchestration_pipeline_pb2.Query.DESCRIPTOR.fields_by_name["inline"]
    )
    required_field = orchestration_pipeline_pb2.OrchestrationPipeline.DESCRIPTOR.fields_by_name[
        "pipeline_id"
    ]
    unoptioned_enum = (
        orchestration_pipeline_pb2.TriggerRule.DESCRIPTOR.values_by_name[
            "all_success"
        ]
    )
    synthetic_unoptioned_enum = (
        synthetic_schema.parent_a_cls.DESCRIPTOR.fields_by_name[
            "mode"
        ].enum_type.values_by_name["BATCH"]
    )
    before_required = list(required_field.GetOptions().ListFields())

    RunnerCompatibilityValidator.validate(
        pipeline, runner="airflow", runtime_version="2.10.5+composer"
    )
    RunnerCompatibilityValidator.validate(
        synthetic_schema.root_cls(
            airflow_only=synthetic_schema.parent_a_cls(
                label="hi", mode=synthetic_schema.mode_batch
            )
        ),
        runner="airflow",
        runtime_version="2.10",
    )

    assert not unoptioned_field.has_options
    assert unoptioned_field.GetOptions().ListFields() == []
    assert list(required_field.GetOptions().ListFields()) == before_required
    assert not unoptioned_enum.has_options
    assert unoptioned_enum.GetOptions().ListFields() == []
    assert not synthetic_unoptioned_enum.has_options
    assert synthetic_unoptioned_enum.GetOptions().ListFields() == []


@pytest.mark.parametrize(
    ("runtime_version", "expected_compatible"),
    [
        (None, True),
        ("2.9", True),
        ("2.9.0", True),
        ("2.10.5+composer", True),
        ("2.10.5-build.1", True),
        ("3.0", True),
        ("2.8", False),
        ("2.8.9", False),
        ("2.9.0rc1", False),
        ("2.9.0.dev0", False),
    ],
)
def test_baseline_pipeline_airflow_compatibility(
    runtime_version: str | None,
    expected_compatible: bool,
) -> None:
    """Verifies a baseline Airflow 2.9 pipeline passes at >= 2.9 and fails below."""
    pipeline = build_baseline_pipeline()
    expected_paths = [
        "model_version",
        "pipeline_id",
        "runner",
        "owner",
        "defaults.project_id",
        "defaults.location",
        "defaults.retry_policy",
        "triggers[0].schedule",
        "actions[0].python",
        "actions[1].sql",
        "actions[2].pipeline",
        "actions[3].ai",
        "actions[4].airflow_task",
        "tags",
    ]

    issues = RunnerCompatibilityValidator.validate(
        pipeline, runner="airflow", runtime_version=runtime_version
    )

    if expected_compatible:
        assert issues == []
    else:
        assert issues == [
            CompatibilityIssue(
                field_path=path,
                runner="airflow",
                runtime_version=runtime_version,
                required_min_version="2.9",
                supported_runners=("airflow",),
            )
            for path in expected_paths
        ]


@pytest.mark.parametrize(
    ("runtime_version", "expected_compatible"),
    [
        (None, True),
        ("2.10.5+composer", False),
        ("2.10.5-build.1", False),
        ("2.11.0rc1", False),
        ("2.11.0.dev0", False),
        ("2.11", True),
        ("2.11.0", True),
        ("2.11.0+composer", True),
        ("2.11.0-build.1", True),
        ("3.0", True),
    ],
)
def test_custom_job_override_airflow_version_boundary(
    runtime_version: str | None,
    expected_compatible: bool,
) -> None:
    """Verifies create_and_run_custom_job requires Airflow >= 2.11 or static check."""
    pipeline = orchestration_pipeline_pb2.OrchestrationPipeline(
        model_version="1.0",
        pipeline_id="ai_custom_job",
        runner=orchestration_pipeline_pb2.airflow,
        actions=[
            orchestration_pipeline_pb2.Action(
                ai=orchestration_pipeline_pb2.AIAction(
                    name="train_model",
                    agent_platform=orchestration_pipeline_pb2.AgentPlatform(
                        create_and_run_custom_job=(
                            orchestration_pipeline_pb2.AgentPlatformCreateAndRunCustomJob(
                                execution_timeout="PT1H"
                            )
                        )
                    ),
                )
            )
        ],
    )

    issues = RunnerCompatibilityValidator.validate(
        pipeline, runner="airflow", runtime_version=runtime_version
    )

    if expected_compatible:
        assert issues == []
    else:
        assert issues == [
            CompatibilityIssue(
                field_path=(
                    "actions[0].ai.agent_platform.create_and_run_custom_job"
                ),
                runner="airflow",
                runtime_version=runtime_version,
                required_min_version="2.11",
                supported_runners=("airflow",),
            )
        ]


@pytest.mark.parametrize(
    ("runtime_version", "expected_compatible"),
    [
        (None, True),
        ("2.8", False),
        ("2.9", True),
        ("2.10.5+composer", True),
        ("3.2.2+composer", True),
        ("3.3", True),
    ],
)
def test_exponential_backoff_base_fields_compatible_with_airflow_2_9(
    runtime_version: str | None,
    expected_compatible: bool,
) -> None:
    """Verifies initial_delay and max_delay work on Airflow >= 2.9."""
    pipeline = orchestration_pipeline_pb2.OrchestrationPipeline(
        model_version="1.0",
        pipeline_id="exp_backoff_base",
        runner=orchestration_pipeline_pb2.airflow,
        defaults=orchestration_pipeline_pb2.Defaults(
            project_id="my-project",
            location="us-central1",
            retry_policy=orchestration_pipeline_pb2.RetryPolicy(
                max_retries=2,
                exponential_backoff=orchestration_pipeline_pb2.ExponentialBackoffStrategy(
                    initial_delay="PT10S",
                    max_delay="PT5M",
                ),
            ),
        ),
    )

    issues = RunnerCompatibilityValidator.validate(
        pipeline, runner="airflow", runtime_version=runtime_version
    )

    if expected_compatible:
        assert issues == []
    else:
        assert [issue.field_path for issue in issues] == [
            "model_version",
            "pipeline_id",
            "runner",
            "defaults.project_id",
            "defaults.location",
            "defaults.retry_policy",
        ]


@pytest.mark.parametrize(
    ("runtime_version", "expected_compatible"),
    [
        (None, True),
        ("2.9", False),
        ("2.10.5+composer", False),
        ("2.11.1-build.23", False),
        ("3.0", False),
        ("3.1.7", False),
        ("3.2.2+composer", False),
        ("3.3.0rc1", False),
        ("3.3", True),
        ("3.3.1+composer", True),
    ],
)
@pytest.mark.parametrize("randomize_jitter", [False, True])
@pytest.mark.parametrize("multiplier", [0.0, 2.0, 3.0])
def test_exponential_backoff_custom_fields_require_airflow_3_3(
    runtime_version: str | None,
    expected_compatible: bool,
    randomize_jitter: bool,
    multiplier: float,
) -> None:
    """Verifies explicit backoff options require Airflow >= 3.3 even at defaults."""
    pipeline = orchestration_pipeline_pb2.OrchestrationPipeline(
        model_version="1.0",
        pipeline_id="exp_backoff_custom",
        runner=orchestration_pipeline_pb2.airflow,
        defaults=orchestration_pipeline_pb2.Defaults(
            retry_policy=orchestration_pipeline_pb2.RetryPolicy(
                max_retries=2,
                exponential_backoff=orchestration_pipeline_pb2.ExponentialBackoffStrategy(
                    initial_delay="PT10S",
                    multiplier=multiplier,
                    randomize_jitter=randomize_jitter,
                ),
            ),
        ),
        actions=[
            orchestration_pipeline_pb2.Action(
                python=orchestration_pipeline_pb2.PythonAction(
                    name="py_step",
                    main_file_path="main.py",
                    retry_policy=orchestration_pipeline_pb2.RetryPolicy(
                        max_retries=1,
                        exponential_backoff=orchestration_pipeline_pb2.ExponentialBackoffStrategy(
                            initial_delay="PT5S",
                            randomize_jitter=randomize_jitter,
                        ),
                    ),
                    engine=orchestration_pipeline_pb2.PythonEngine(
                        local=orchestration_pipeline_pb2.LocalEngine()
                    ),
                )
            )
        ],
    )

    issues = RunnerCompatibilityValidator.validate(
        pipeline, runner="airflow", runtime_version=runtime_version
    )

    if expected_compatible:
        assert issues == []
    else:
        assert issues == [
            CompatibilityIssue(
                field_path="defaults.retry_policy.exponential_backoff.multiplier",
                runner="airflow",
                runtime_version=runtime_version,
                required_min_version="3.3",
                supported_runners=("airflow",),
            ),
            CompatibilityIssue(
                field_path=(
                    "defaults.retry_policy.exponential_backoff.randomize_jitter"
                ),
                runner="airflow",
                runtime_version=runtime_version,
                required_min_version="3.3",
                supported_runners=("airflow",),
            ),
            CompatibilityIssue(
                field_path=(
                    "actions[0].python.retry_policy.exponential_backoff."
                    "randomize_jitter"
                ),
                runner="airflow",
                runtime_version=runtime_version,
                required_min_version="3.3",
                supported_runners=("airflow",),
            ),
        ]


def test_unsupported_runner_reports_highest_incompatible_capability_roots() -> (
    None
):
    """Verifies unsupported runner stops per top-level subtree without child noise."""
    pipeline = orchestration_pipeline_pb2.OrchestrationPipeline(
        model_version="1.0",
        pipeline_id="unsupported_runner_pipeline",
        owner="data-eng",
        defaults=orchestration_pipeline_pb2.Defaults(project_id="my-project"),
        triggers=[
            orchestration_pipeline_pb2.Trigger(
                schedule=orchestration_pipeline_pb2.ScheduleTrigger(
                    interval="0 0 * * *"
                )
            )
        ],
        actions=[
            orchestration_pipeline_pb2.Action(
                airflow_task=orchestration_pipeline_pb2.AirflowTaskAction(
                    name="custom_op",
                    operator_class="airflow.operators.empty.EmptyOperator",
                )
            ),
            orchestration_pipeline_pb2.Action(
                sql=orchestration_pipeline_pb2.SqlAction(
                    name="sql_op",
                    engine=orchestration_pipeline_pb2.SqlEngine(
                        bigquery=orchestration_pipeline_pb2.BigQueryEngine()
                    ),
                )
            ),
        ],
    )

    issues = RunnerCompatibilityValidator.validate(
        pipeline, runner="other_runner"
    )

    assert issues == [
        CompatibilityIssue(
            field_path=path,
            runner="other_runner",
            runtime_version=None,
            required_min_version=None,
            supported_runners=("airflow",),
        )
        for path in [
            "model_version",
            "pipeline_id",
            "owner",
            "defaults",
            "triggers",
            "actions",
        ]
    ]


def test_real_pipeline_map_and_struct_fields_traversed_cleanly() -> None:
    """Verifies map<string, Message> fields are walked and Struct internals are skipped."""
    default_val = struct_pb2.Value(string_value="hello")
    pipeline = orchestration_pipeline_pb2.OrchestrationPipeline(
        model_version="1.0",
        pipeline_id="params_pipeline",
        parameters={
            "region": orchestration_pipeline_pb2.Parameter(
                type=orchestration_pipeline_pb2.Parameter.Type.string,
                default_value=default_val,
            )
        },
        actions=[
            orchestration_pipeline_pb2.Action(
                python=orchestration_pipeline_pb2.PythonAction(
                    name="py_step",
                    engine=orchestration_pipeline_pb2.PythonEngine(
                        local=orchestration_pipeline_pb2.LocalEngine()
                    ),
                )
            )
        ],
    )

    issues = RunnerCompatibilityValidator.validate(
        pipeline, runner="airflow", runtime_version="2.9"
    )

    assert issues == []


def test_inheritance_allows_descendants_when_parent_matches(
    synthetic_schema: SyntheticSchema,
) -> None:
    """Verifies unannotated child fields inherit compatibility from their parent."""
    msg = synthetic_schema.root_cls(
        universal="ok",
        multi_runner=synthetic_schema.parent_b_cls(
            label="inherited",
            retry=synthetic_schema.shared_retry_cls(retries=3),
        ),
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner="runner_b", runtime_version="1.0"
    )

    assert issues == []


def test_inheritance_prunes_descendants_when_parent_incompatible(
    synthetic_schema: SyntheticSchema,
) -> None:
    """Verifies failing parent reports once without duplicate child or enum issues."""
    msg = synthetic_schema.root_cls(
        airflow_only=synthetic_schema.parent_a_cls(
            label="nested",
            v3_flag="flag",
            mode=synthetic_schema.mode_dynamic,
            retry=synthetic_schema.shared_retry_cls(jitter=True),
        )
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner="runner_b", runtime_version="1.0"
    )

    assert issues == [
        CompatibilityIssue(
            field_path="airflow_only",
            runner="runner_b",
            runtime_version="1.0",
            required_min_version=None,
            supported_runners=("airflow",),
        )
    ]


@pytest.mark.parametrize(
    ("runtime_version", "expected_compatible"),
    [
        (None, True),
        ("2", False),
        ("2.9.9", False),
        ("2.10", False),
        ("3.0.0.dev0", False),
        ("3.0.0a1", False),
        ("3.0.0b1.post1", False),
        ("3.0.0rc", False),
        ("3.0.0RC1", False),
        ("3", True),
        ("3.0", True),
        ("3.0.0", True),
        ("3.0.0+composer", True),
        ("3.0.0-build.1", True),
        ("3.0.0-build.1+composer", True),
        ("3.0.0.post", True),
        ("3.0.0.post1", True),
        ("3.0.0-1", True),
    ],
)
def test_child_override_narrows_min_version_and_pep440_ordering(
    synthetic_schema: SyntheticSchema,
    runtime_version: str | None,
    expected_compatible: bool,
) -> None:
    """Verifies child min_version narrowing across static, PEP 440, and Composer versions."""
    msg = synthetic_schema.root_cls(
        airflow_only=synthetic_schema.parent_a_cls(v3_flag="needs-v3")
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner="airflow", runtime_version=runtime_version
    )

    if expected_compatible:
        assert issues == []
    else:
        assert issues == [
            CompatibilityIssue(
                field_path="airflow_only.v3_flag",
                runner="airflow",
                runtime_version=runtime_version,
                required_min_version="3.0",
                supported_runners=("airflow",),
            )
        ]


def test_child_override_narrows_supported_runners(
    synthetic_schema: SyntheticSchema,
) -> None:
    """Verifies a child field can restrict runners compared to a multi-runner parent."""
    msg = synthetic_schema.root_cls(
        multi_runner=synthetic_schema.parent_b_cls(
            label="ok",
            airflow_only_flag="restricted",
        )
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner="runner_b", runtime_version=None
    )

    assert issues == [
        CompatibilityIssue(
            field_path="multi_runner.airflow_only_flag",
            runner="runner_b",
            runtime_version=None,
            required_min_version=None,
            supported_runners=("airflow",),
        )
    ]


@pytest.mark.parametrize(
    ("runtime_version", "expected_issues"),
    [
        (
            "2.5",
            [
                CompatibilityIssue(
                    field_path="multi_runner.multi_entry_flag",
                    runner="airflow",
                    runtime_version="2.5",
                    required_min_version="2.8",
                    supported_runners=("airflow",),
                )
            ],
        ),
        ("2.8", []),
        ("3.2", []),
    ],
    ids=["below-lowest-min", "meets-lowest-min", "meets-highest-min"],
)
def test_multiple_entries_for_same_runner_use_lowest_min_version(
    synthetic_schema: SyntheticSchema,
    runtime_version: str,
    expected_issues: list[CompatibilityIssue],
) -> None:
    """Verifies duplicate runner entries accept any satisfied entry and report the lowest."""
    msg = synthetic_schema.root_cls(
        multi_runner=synthetic_schema.parent_b_cls(multi_entry_flag="val")
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner="airflow", runtime_version=runtime_version
    )

    assert issues == expected_issues


def test_shared_message_inherits_context_from_each_instance_path(
    synthetic_schema: SyntheticSchema,
) -> None:
    """Verifies a shared message inherits distinct runner rules per instance path."""
    msg = synthetic_schema.root_cls(
        airflow_only=synthetic_schema.parent_a_cls(
            retry=synthetic_schema.shared_retry_cls(retries=1)
        ),
        multi_runner=synthetic_schema.parent_b_cls(
            retry=synthetic_schema.shared_retry_cls(retries=2)
        ),
        global_retries=[synthetic_schema.shared_retry_cls(retries=3)],
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner="runner_b", runtime_version=None
    )

    assert issues == [
        CompatibilityIssue(
            field_path="airflow_only",
            runner="runner_b",
            runtime_version=None,
            required_min_version=None,
            supported_runners=("airflow",),
        )
    ]


def test_shared_message_intrinsic_override_applies_across_all_usages(
    synthetic_schema: SyntheticSchema,
) -> None:
    """Verifies an explicit supported_on on a shared message field applies everywhere."""
    msg = synthetic_schema.root_cls(
        airflow_only=synthetic_schema.parent_a_cls(
            retry=synthetic_schema.shared_retry_cls(jitter=True),
            named_retries={
                "primary": synthetic_schema.shared_retry_cls(jitter=True)
            },
        ),
        multi_runner=synthetic_schema.parent_b_cls(
            retry=synthetic_schema.shared_retry_cls(jitter=True)
        ),
        global_retries=[synthetic_schema.shared_retry_cls(jitter=True)],
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner="airflow", runtime_version="2.10"
    )

    assert [issue.field_path for issue in issues] == [
        "airflow_only.retry.jitter",
        "airflow_only.named_retries['primary'].jitter",
        "multi_runner.retry.jitter",
        "global_retries[0].jitter",
    ]
    assert all(issue.required_min_version == "3.0" for issue in issues)


@pytest.mark.parametrize(
    ("mode", "runner", "runtime_version", "expected_issues"),
    [
        (MODE_BATCH, "airflow", "2.0", []),
        (MODE_BATCH, "runner_b", "1.0", []),
        (
            MODE_DYNAMIC,
            "airflow",
            "2.10",
            [
                CompatibilityIssue(
                    field_path="multi_runner.mode",
                    runner="airflow",
                    runtime_version="2.10",
                    required_min_version="3.0",
                    supported_runners=("airflow",),
                    enum_value="DYNAMIC_TASK_MAPPING",
                )
            ],
        ),
        (MODE_DYNAMIC, "airflow", "3.0", []),
        (MODE_DYNAMIC, "airflow", None, []),
        (
            MODE_DYNAMIC,
            "runner_b",
            None,
            [
                CompatibilityIssue(
                    field_path="multi_runner.mode",
                    runner="runner_b",
                    runtime_version=None,
                    required_min_version=None,
                    supported_runners=("airflow",),
                    enum_value="DYNAMIC_TASK_MAPPING",
                )
            ],
        ),
        (MODE_RUNNER_B_NATIVE, "runner_b", "0.1", []),
        (
            MODE_RUNNER_B_NATIVE,
            "airflow",
            "3.0",
            [
                CompatibilityIssue(
                    field_path="multi_runner.mode",
                    runner="airflow",
                    runtime_version="3.0",
                    required_min_version=None,
                    supported_runners=("runner_b",),
                    enum_value="RUNNER_B_NATIVE",
                )
            ],
        ),
        (999, "airflow", "2.0", []),
    ],
    ids=[
        "unrestricted-enum-airflow",
        "unrestricted-enum-runner-b",
        "restricted-enum-below-min-version",
        "restricted-enum-at-min-version",
        "restricted-enum-static-no-version",
        "restricted-enum-unsupported-runner",
        "unversioned-enum-supported-runner",
        "unversioned-enum-unsupported-runner",
        "unknown-enum-number-ignored",
    ],
)
def test_enum_value_supported_on_singular_field(
    synthetic_schema: SyntheticSchema,
    mode: int,
    runner: str,
    runtime_version: str | None,
    expected_issues: list[CompatibilityIssue],
) -> None:
    """Verifies enum_value_supported_on checks version and runner restrictions."""
    msg = synthetic_schema.root_cls(
        multi_runner=synthetic_schema.parent_b_cls(mode=mode)
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner=runner, runtime_version=runtime_version
    )

    assert issues == expected_issues


def test_enum_value_supported_on_repeated_and_map_fields(
    synthetic_schema: SyntheticSchema,
) -> None:
    """Verifies repeated and map enum checks sort keys and format repr cleanly."""
    msg = synthetic_schema.root_cls(
        airflow_only=synthetic_schema.parent_a_cls(
            extra_modes=[
                synthetic_schema.mode_batch,
                synthetic_schema.mode_dynamic,
            ],
            mode_map={
                "z_v3": synthetic_schema.mode_dynamic,
                "safe": synthetic_schema.mode_batch,
                "a_v3": synthetic_schema.mode_dynamic,
                "b'quote": synthetic_schema.mode_dynamic,
            },
            int_mode_map={
                20: synthetic_schema.mode_dynamic,
                1: synthetic_schema.mode_batch,
                2: synthetic_schema.mode_dynamic,
            },
        )
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner="airflow", runtime_version="2.10"
    )

    assert issues == [
        CompatibilityIssue(
            field_path="airflow_only.extra_modes[1]",
            runner="airflow",
            runtime_version="2.10",
            required_min_version="3.0",
            supported_runners=("airflow",),
            enum_value="DYNAMIC_TASK_MAPPING",
        ),
        CompatibilityIssue(
            field_path="airflow_only.mode_map['a_v3']",
            runner="airflow",
            runtime_version="2.10",
            required_min_version="3.0",
            supported_runners=("airflow",),
            enum_value="DYNAMIC_TASK_MAPPING",
        ),
        CompatibilityIssue(
            field_path='airflow_only.mode_map["b\'quote"]',
            runner="airflow",
            runtime_version="2.10",
            required_min_version="3.0",
            supported_runners=("airflow",),
            enum_value="DYNAMIC_TASK_MAPPING",
        ),
        CompatibilityIssue(
            field_path="airflow_only.mode_map['z_v3']",
            runner="airflow",
            runtime_version="2.10",
            required_min_version="3.0",
            supported_runners=("airflow",),
            enum_value="DYNAMIC_TASK_MAPPING",
        ),
        CompatibilityIssue(
            field_path="airflow_only.int_mode_map[2]",
            runner="airflow",
            runtime_version="2.10",
            required_min_version="3.0",
            supported_runners=("airflow",),
            enum_value="DYNAMIC_TASK_MAPPING",
        ),
        CompatibilityIssue(
            field_path="airflow_only.int_mode_map[20]",
            runner="airflow",
            runtime_version="2.10",
            required_min_version="3.0",
            supported_runners=("airflow",),
            enum_value="DYNAMIC_TASK_MAPPING",
        ),
    ]


def test_message_map_entries_report_in_deterministic_sorted_key_order(
    synthetic_schema: SyntheticSchema,
) -> None:
    """Verifies message-valued maps emit issues sorted by map key."""
    msg = synthetic_schema.root_cls(
        airflow_only=synthetic_schema.parent_a_cls(
            named_retries={
                "zeta": synthetic_schema.shared_retry_cls(jitter=True),
                "alpha": synthetic_schema.shared_retry_cls(jitter=True),
                "mid": synthetic_schema.shared_retry_cls(retries=1),
            }
        )
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner="airflow", runtime_version="2.10"
    )

    assert [issue.field_path for issue in issues] == [
        "airflow_only.named_retries['alpha'].jitter",
        "airflow_only.named_retries['zeta'].jitter",
    ]


def test_supported_runners_intersects_child_and_enum_with_parent_context(
    synthetic_schema: SyntheticSchema,
) -> None:
    """Verifies child and enum issues exclude runners forbidden by ancestors."""
    msg = synthetic_schema.root_cls(
        airflow_only=synthetic_schema.parent_a_cls(
            mode=synthetic_schema.mode_runner_b_only,
            retry=synthetic_schema.shared_retry_cls(cross_runner_v3=True),
        ),
        multi_runner=synthetic_schema.parent_b_cls(
            retry=synthetic_schema.shared_retry_cls(cross_runner_v3=True),
        ),
        global_retries=[
            synthetic_schema.shared_retry_cls(cross_runner_v3=True)
        ],
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner="airflow", runtime_version="2.10"
    )

    assert issues == [
        CompatibilityIssue(
            field_path="airflow_only.retry.cross_runner_v3",
            runner="airflow",
            runtime_version="2.10",
            required_min_version="3.0",
            supported_runners=("airflow",),
        ),
        CompatibilityIssue(
            field_path="airflow_only.mode",
            runner="airflow",
            runtime_version="2.10",
            required_min_version=None,
            supported_runners=(),
            enum_value="RUNNER_B_NATIVE",
        ),
        CompatibilityIssue(
            field_path="multi_runner.retry.cross_runner_v3",
            runner="airflow",
            runtime_version="2.10",
            required_min_version="3.0",
            supported_runners=("airflow", "runner_b"),
        ),
        CompatibilityIssue(
            field_path="global_retries[0].cross_runner_v3",
            runner="airflow",
            runtime_version="2.10",
            required_min_version="3.0",
            supported_runners=("airflow", "runner_b"),
        ),
    ]
    assert "(supported on: none)" in str(issues[1])


def test_unknown_enum_number_does_not_abort_remaining_fields_or_items(
    synthetic_schema: SyntheticSchema,
) -> None:
    """Verifies unknown enum numbers skip cleanly without aborting sibling checks."""
    msg = synthetic_schema.root_cls(
        airflow_only=synthetic_schema.parent_a_cls(
            mode=999,
            extra_modes=[999, synthetic_schema.mode_dynamic],
            mode_map={
                "a_unknown": 999,
                "z_v3": synthetic_schema.mode_dynamic,
            },
            named_retries={
                "z_retry": synthetic_schema.shared_retry_cls(jitter=True)
            },
        )
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner="airflow", runtime_version="2.10"
    )

    assert [issue.field_path for issue in issues] == [
        "airflow_only.extra_modes[1]",
        "airflow_only.mode_map['z_v3']",
        "airflow_only.named_retries['z_retry'].jitter",
    ]


@pytest.mark.parametrize(
    ("runner", "runtime_version"),
    [
        ("airflow", None),
        ("airflow", "2.10"),
        ("runner_b", "1.0"),
    ],
    ids=[
        "airflow-static-no-version",
        "airflow-versioned",
        "runner-b-with-version",
    ],
)
def test_untagged_root_fields_fail_unsupported_by_default_and_prune(
    synthetic_schema: SyntheticSchema,
    runner: str,
    runtime_version: str | None,
) -> None:
    """Verifies untagged scalar, message, and enum root fields fail without child noise."""
    msg = synthetic_schema.root_cls(
        universal="ok",
        untagged_field="secret",
        untagged_submessage=synthetic_schema.shared_retry_cls(
            retries=1, jitter=True
        ),
        untagged_mode=synthetic_schema.mode_dynamic,
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner=runner, runtime_version=runtime_version
    )

    assert issues == [
        CompatibilityIssue(
            field_path=path,
            runner=runner,
            runtime_version=runtime_version,
            required_min_version=None,
            supported_runners=(),
            enum_value=None,
        )
        for path in [
            "untagged_field",
            "untagged_submessage",
            "untagged_mode",
        ]
    ]
    assert "(supported on: none)" in str(issues[0])


def test_untagged_root_field_does_not_abort_sibling_compatibility_checks(
    synthetic_schema: SyntheticSchema,
) -> None:
    """Verifies failing an untagged root field still validates sibling fields."""
    msg = synthetic_schema.root_cls(
        airflow_only=synthetic_schema.parent_a_cls(v3_flag="needs-v3"),
        untagged_field="secret",
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner="airflow", runtime_version="2.10"
    )

    assert issues == [
        CompatibilityIssue(
            field_path="airflow_only.v3_flag",
            runner="airflow",
            runtime_version="2.10",
            required_min_version="3.0",
            supported_runners=("airflow",),
        ),
        CompatibilityIssue(
            field_path="untagged_field",
            runner="airflow",
            runtime_version="2.10",
            required_min_version=None,
            supported_runners=(),
        ),
    ]


@pytest.mark.parametrize(
    ("runner", "runtime_version"),
    [
        ("airflow", None),
        ("airflow", "2.10"),
        ("other_runner", None),
    ],
    ids=["airflow-static", "airflow-versioned", "other-runner-static"],
)
def test_empty_root_message_with_untagged_schema_fields_has_no_issues(
    synthetic_schema: SyntheticSchema,
    runner: str,
    runtime_version: str | None,
) -> None:
    """Verifies unset untagged schema fields do not trigger false positives."""
    msg = synthetic_schema.root_cls()

    issues = RunnerCompatibilityValidator.validate(
        msg, runner=runner, runtime_version=runtime_version
    )

    assert issues == []


def test_real_pipeline_top_level_and_defaults_capabilities_checked() -> None:
    """Verifies newly tagged top-level and Defaults fields validate on runner and version."""
    pipeline = orchestration_pipeline_pb2.OrchestrationPipeline(
        description="Tagged top-level fields",
        defaults=orchestration_pipeline_pb2.Defaults(
            execution_config=orchestration_pipeline_pb2.ExecutionConfig(
                retries=1
            ),
            retry_policy=orchestration_pipeline_pb2.RetryPolicy(max_retries=2),
        ),
        tags=["nightly"],
        notifications=orchestration_pipeline_pb2.Notification(
            on_pipeline_failure=orchestration_pipeline_pb2.OnPipelineFailure(
                email=["alerts@example.com"]
            )
        ),
        parameters={
            "env": orchestration_pipeline_pb2.Parameter(
                type=orchestration_pipeline_pb2.Parameter.Type.string,
                default_value=struct_pb2.Value(string_value="prod"),
            )
        },
        dynamic_bindings={"defaults.project_id": "parameters.env"},
    )

    airflow_2_8_issues = RunnerCompatibilityValidator.validate(
        pipeline, runner="airflow", runtime_version="2.8"
    )
    airflow_2_9_issues = RunnerCompatibilityValidator.validate(
        pipeline, runner="airflow", runtime_version="2.9"
    )
    other_runner_issues = RunnerCompatibilityValidator.validate(
        pipeline, runner="other_runner"
    )

    assert [issue.field_path for issue in airflow_2_8_issues] == [
        "description",
        "defaults.execution_config",
        "defaults.retry_policy",
        "tags",
        "notifications",
        "parameters",
        "dynamic_bindings",
    ]
    assert airflow_2_9_issues == []
    assert [issue.field_path for issue in other_runner_issues] == [
        "description",
        "defaults",
        "tags",
        "notifications",
        "parameters",
        "dynamic_bindings",
    ]


@pytest.mark.parametrize(
    ("runner", "runtime_version", "expected_match"),
    [
        ("", None, "Target runner must be a non-empty string"),
        ("   ", None, "Target runner must be a non-empty string"),
        (" airflow ", None, "Target runner must be a non-empty string"),
        ("air flow", None, "Target runner must be a non-empty string"),
        (
            orchestration_pipeline_pb2.airflow,
            None,
            "Target runner must be a non-empty string",
        ),
        (None, None, "Target runner must be a non-empty string"),
        *[
            ("airflow", bad_version, "Invalid version string")
            for bad_version in (
                "",
                "abc",
                "2..0",
                "2.10.5.1",
                "2.10\n",
                " 2.10",
                "٢.٠",
                "2.١٠",
                "1!2.10.5",
                "v2.10.5",
                "2.10.5+",
                "2.10.5-build",
                "2.10.5-build.",
                "2.10.5-build.abc",
                "2.10.5-foo",
                123,
            )
        ],
    ],
)
def test_invalid_inputs_raise_value_error(
    runner: Any,
    runtime_version: Any,
    expected_match: str,
) -> None:
    """Verifies invalid runner or malformed runtime_version raises ValueError."""
    pipeline = orchestration_pipeline_pb2.OrchestrationPipeline()

    with pytest.raises(ValueError, match=expected_match):
        RunnerCompatibilityValidator.validate(
            pipeline,
            runner=runner,
            runtime_version=runtime_version,
        )


@pytest.mark.parametrize(
    ("issue", "expected_str"),
    [
        (
            CompatibilityIssue(
                field_path="actions[0].ai.agent_platform.create_and_run_custom_job",
                runner="airflow",
                runtime_version="2.10.5",
                required_min_version="2.11",
                supported_runners=("airflow",),
            ),
            (
                "Field 'actions[0].ai.agent_platform.create_and_run_custom_job'"
                " requires runner 'airflow' version >= 2.11 (target: 2.10.5)."
            ),
        ),
        (
            CompatibilityIssue(
                field_path="actions[0].airflow_task",
                runner="other_runner",
                supported_runners=("airflow",),
            ),
            (
                "Field 'actions[0].airflow_task' is not supported on runner "
                "'other_runner' (supported on: airflow)."
            ),
        ),
        (
            CompatibilityIssue(
                field_path="actions[0].mode",
                runner="airflow",
                runtime_version="2.10",
                required_min_version="3.0",
                supported_runners=("airflow",),
                enum_value="DYNAMIC_TASK_MAPPING",
            ),
            (
                "Enum value 'DYNAMIC_TASK_MAPPING' on field 'actions[0].mode' "
                "requires runner 'airflow' version >= 3.0 (target: 2.10)."
            ),
        ),
        (
            CompatibilityIssue(
                field_path="actions[0].mode",
                runner="other_runner",
                supported_runners=(),
                enum_value="DYNAMIC_TASK_MAPPING",
            ),
            (
                "Enum value 'DYNAMIC_TASK_MAPPING' on field 'actions[0].mode' "
                "is not supported on runner 'other_runner' "
                "(supported on: none)."
            ),
        ),
    ],
    ids=[
        "field-version",
        "field-runner",
        "enum-version",
        "enum-runner-none",
    ],
)
def test_compatibility_issue_str(
    issue: CompatibilityIssue, expected_str: str
) -> None:
    """Verifies CompatibilityIssue.__str__ formatting across all failure modes."""
    formatted = str(issue)

    assert formatted == expected_str


def _resolve_msg_cls(
    synthetic_schema: SyntheticSchema,
    msg_target: str | type[Message],
) -> type[Message]:
    """Resolves a SyntheticSchema attribute name or concrete Message class."""
    if isinstance(msg_target, str):
        return getattr(synthetic_schema, msg_target)

    return msg_target


@pytest.mark.parametrize(
    ("msg_target", "field_name", "expected"),
    [
        ("parent_a_cls", "dynamic_bindings", True),
        (orchestration_pipeline_pb2.SqlAction, "params", False),
    ],
    ids=[
        "dynamic-bindings-string-map",
        "non-dynamic-string-map",
    ],
)
def test_is_dynamic_bindings_field_distinguishes_map_types(
    synthetic_schema: SyntheticSchema,
    msg_target: str | type[Message],
    field_name: str,
    expected: bool,
) -> None:
    """Verifies _is_dynamic_bindings_field matches only dynamic_bindings."""
    msg_cls = _resolve_msg_cls(synthetic_schema, msg_target)
    field = msg_cls.DESCRIPTOR.fields_by_name[field_name]

    result = _is_dynamic_bindings_field(field)

    assert result is expected


@pytest.fixture(scope="module")
def malformed_dynamic_bindings_fields() -> dict[str, FieldDescriptor]:
    """Builds fields literally named dynamic_bindings with invalid types."""
    fdp_field = descriptor_pb2.FieldDescriptorProto
    fdp = descriptor_pb2.FileDescriptorProto(
        name="runner_compatibility_malformed_bindings_test.proto",
        package="compat_test",
        syntax="proto3",
    )

    scalar_msg = fdp.message_type.add(name="Scalar")
    _add_field(scalar_msg, "dynamic_bindings", 1, fdp_field.TYPE_STRING)

    map_specs = (
        ("IntVal", fdp_field.TYPE_STRING, fdp_field.TYPE_INT32),
        ("IntKey", fdp_field.TYPE_INT32, fdp_field.TYPE_STRING),
    )
    for msg_name, key_type, value_type in map_specs:
        msg = fdp.message_type.add(name=msg_name)
        _add_map_field(
            msg, "dynamic_bindings", 1, "Entry", key_type, value_type
        )

    pool = descriptor_pool.DescriptorPool()
    file_desc = pool.Add(fdp)
    assert file_desc is not None
    return {
        msg_name: file_desc.message_types_by_name[msg_name].fields_by_name[
            "dynamic_bindings"
        ]
        for msg_name in ("Scalar", "IntVal", "IntKey")
    }


@pytest.mark.parametrize("variant", ["Scalar", "IntVal", "IntKey"])
def test_is_dynamic_bindings_field_rejects_malformed_dynamic_bindings(
    malformed_dynamic_bindings_fields: dict[str, FieldDescriptor],
    variant: str,
) -> None:
    """Verifies non-string or non-map fields named dynamic_bindings fail."""
    field = malformed_dynamic_bindings_fields[variant]

    result = _is_dynamic_bindings_field(field)

    assert result is False


@pytest.mark.parametrize(
    ("raw_segment", "expected"),
    [
        ("universal", ("universal", None)),
        ("airflowOnly", ("airflow_only", None)),
        ("global_retries[2]", ("global_retries", 2)),
        ("global_retries[01]", ("global_retries", 1)),
        ("globalRetries[1]", ("global_retries", 1)),
    ],
    ids=[
        "snake-case-field",
        "camel-case-field",
        "indexed-repeated-field",
        "leading-zero-index-normalized",
        "camel-case-indexed-repeated-field",
    ],
)
def test_binding_segment_parse_resolves_valid_segments(
    synthetic_schema: SyntheticSchema,
    raw_segment: str,
    expected: tuple[str, int | None],
) -> None:
    """Verifies _BindingSegment.parse resolves camelCase and indexed fields."""
    root_desc = synthetic_schema.root_cls.DESCRIPTOR

    segment = _BindingSegment.parse(root_desc, raw_segment)

    assert segment is not None
    assert (segment.field.name, segment.list_index) == expected


@pytest.mark.parametrize(
    ("msg_target", "raw_segment"),
    [
        ("root_cls", "global_retries[0][1]"),
        ("root_cls", "global_retries[-1]"),
        ("root_cls", "universal[0]"),
        ("root_cls", "dynamic_bindings[0]"),
        ("root_cls", "nonexistent[0]"),
        ("root_cls", "nonexistent"),
        ("root_cls", ""),
        ("parent_a_cls", "extra_modes[0]"),
        (orchestration_pipeline_pb2.OrchestrationPipeline, "tags[0]"),
    ],
    ids=[
        "multi-dim-index",
        "malformed-index-delegated",
        "indexed-scalar",
        "indexed-map",
        "indexed-unknown-field",
        "unknown-field",
        "empty-segment",
        "indexed-repeated-enum",
        "indexed-repeated-scalar",
    ],
)
def test_binding_segment_parse_rejects_invalid_segments(
    synthetic_schema: SyntheticSchema,
    msg_target: str | type[Message],
    raw_segment: str,
) -> None:
    """Verifies _BindingSegment.parse rejects malformed or invalid segments."""
    msg_cls = _resolve_msg_cls(synthetic_schema, msg_target)

    segment = _BindingSegment.parse(msg_cls.DESCRIPTOR, raw_segment)

    assert segment is None


@pytest.mark.parametrize(
    ("msg_target", "raw_path", "path_prefix", "expected_steps"),
    [
        (
            "parent_a_cls",
            "named_retries.primary.jitter",
            "airflow_only",
            [
                ("named_retries", "airflow_only.named_retries"),
                ("jitter", "airflow_only.named_retries['primary'].jitter"),
            ],
        ),
        (
            "root_cls",
            "global_retries[0].jitter",
            "",
            [
                ("global_retries", "global_retries"),
                ("jitter", "global_retries[0].jitter"),
            ],
        ),
        (
            orchestration_pipeline_pb2.AgentPlatformCreateAndRunCustomJob,
            "custom_job.fields",
            "create_and_run_custom_job",
            [("custom_job", "create_and_run_custom_job.custom_job")],
        ),
        ("root_cls", "", "", []),
        (
            "root_cls",
            "airflow_only..v3_flag",
            "",
            [("airflow_only", "airflow_only")],
        ),
        (
            "parent_a_cls",
            "named_retries..jitter",
            "airflow_only",
            [("named_retries", "airflow_only.named_retries")],
        ),
        (
            "root_cls",
            "universal.nested",
            "",
            [("universal", "universal")],
        ),
        (
            "root_cls",
            "global_retries.jitter",
            "",
            [("global_retries", "global_retries")],
        ),
        (
            "parent_a_cls",
            "mode_map.primary.ignored",
            "airflow_only",
            [("mode_map", "airflow_only.mode_map")],
        ),
        (
            "parent_a_cls",
            "int_retries.1.jitter",
            "airflow_only",
            [("int_retries", "airflow_only.int_retries")],
        ),
    ],
    ids=[
        "map-key-and-nested-field",
        "repeated-indexed-field",
        "stops-at-skipped-struct-internal-field",
        "empty-path",
        "empty-intermediate-segment",
        "empty-map-key",
        "scalar-stops-cleanly",
        "unindexed-repeated-stops",
        "scalar-map-stops-cleanly",
        "non-string-map-stops-cleanly",
    ],
)
def test_iter_binding_steps_traverses_paths_and_stops_cleanly(
    synthetic_schema: SyntheticSchema,
    msg_target: str | type[Message],
    raw_path: str,
    path_prefix: str,
    expected_steps: list[tuple[str, str]],
) -> None:
    """Verifies _iter_binding_steps yields steps and halts on boundaries."""
    msg_cls = _resolve_msg_cls(synthetic_schema, msg_target)
    descriptor = msg_cls.DESCRIPTOR

    steps = [
        (field.name, field_path)
        for field, field_path in _iter_binding_steps(
            descriptor=descriptor,
            raw_path=raw_path,
            path_prefix=path_prefix,
        )
    ]

    assert steps == expected_steps


def _build_ai_custom_job_from_builder() -> (
    orchestration_pipeline_pb2.OrchestrationPipeline
):
    """Builds an AI custom job pipeline via OrchestrationPipelineBuilder."""
    return orchestration_pipeline_builder.OrchestrationPipelineBuilder.build(
        {
            "modelVersion": "1.0",
            "pipelineId": "ai_custom_job_dynamic",
            "runner": "airflow",
            "owner": "data-eng",
            "defaults": {
                "projectId": "my-project",
                "location": "us-central1",
            },
            "parameters": {
                "job_spec": {"type": "string", "default": "gcr.io/p/img:v1"},
                "timeout": {"type": "string", "default": "PT1H"},
            },
            "actions": [
                {
                    "ai": {
                        "name": "train_model",
                        "agentPlatform": {
                            "createAndRunCustomJob": {
                                "customJob": {
                                    "image": "${parameters.job_spec}"
                                },
                                "executionTimeout": "${parameters.timeout}",
                            }
                        },
                    }
                }
            ],
        }
    )


def _build_ai_custom_job_direct_proto() -> (
    orchestration_pipeline_pb2.OrchestrationPipeline
):
    """Builds an AI custom job proto with unpopulated agent_platform."""
    custom_job_prefix = "agent_platform.create_and_run_custom_job"
    return orchestration_pipeline_pb2.OrchestrationPipeline(
        model_version="1.0",
        pipeline_id="ai_direct_binding",
        runner=orchestration_pipeline_pb2.airflow,
        actions=[
            orchestration_pipeline_pb2.Action(
                ai=orchestration_pipeline_pb2.AIAction(
                    name="train_model",
                    dynamic_bindings={
                        f"{custom_job_prefix}.custom_job.image": (
                            "parameters.spec"
                        ),
                        f"{custom_job_prefix}.execution_timeout": (
                            "parameters.timeout"
                        ),
                    },
                )
            )
        ],
    )


@pytest.mark.parametrize(
    "build_pipeline",
    [_build_ai_custom_job_from_builder, _build_ai_custom_job_direct_proto],
    ids=["builder", "direct-proto"],
)
@pytest.mark.parametrize(
    ("runtime_version", "expected_issues"),
    [
        (
            "2.10.5+composer",
            [
                CompatibilityIssue(
                    field_path=(
                        "actions[0].ai.agent_platform.create_and_run_custom_job"
                    ),
                    runner="airflow",
                    runtime_version="2.10.5+composer",
                    required_min_version="2.11",
                    supported_runners=("airflow",),
                )
            ],
        ),
        ("2.11.0+composer", []),
    ],
    ids=["below-min-version", "meets-min-version"],
)
def test_ai_custom_job_dynamic_bindings_enforce_compatibility(
    build_pipeline: Callable[
        [], orchestration_pipeline_pb2.OrchestrationPipeline
    ],
    runtime_version: str,
    expected_issues: list[CompatibilityIssue],
) -> None:
    """Verifies AI custom job bindings enforce min_version and deduplicate."""
    pipeline = build_pipeline()

    issues = RunnerCompatibilityValidator.validate(
        pipeline, runner="airflow", runtime_version=runtime_version
    )

    assert set(pipeline.actions[0].ai.dynamic_bindings) == {
        "agent_platform.create_and_run_custom_job.custom_job.image",
        "agent_platform.create_and_run_custom_job.execution_timeout",
    }
    assert issues == expected_issues


def test_dynamic_bindings_walk_nested_map_indexed_and_camelcase_paths(
    synthetic_schema: SyntheticSchema,
) -> None:
    """Verifies dynamic_bindings catches nested targets and skips bad paths."""
    msg = synthetic_schema.root_cls(
        airflow_only=synthetic_schema.parent_a_cls(
            dynamic_bindings={
                "v3Flag": "parameters.flag",
                "v3_flag": "parameters.flag_duplicate",
                "named_retries.primary.jitter": "parameters.jitter",
                "unknown_field": "parameters.ignored",
            }
        ),
        dynamic_bindings={
            "airflow_only.v3_flag": "parameters.outer_duplicate",
            "dynamic_bindings": "parameters.self_map",
            "dynamic_bindings.k": "parameters.self_key",
            "global_retries[0].jitter": "parameters.global_jitter",
        },
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner="airflow", runtime_version="2.10"
    )

    assert issues == [
        CompatibilityIssue(
            field_path="airflow_only.named_retries['primary'].jitter",
            runner="airflow",
            runtime_version="2.10",
            required_min_version="3.0",
            supported_runners=("airflow",),
        ),
        CompatibilityIssue(
            field_path="airflow_only.v3_flag",
            runner="airflow",
            runtime_version="2.10",
            required_min_version="3.0",
            supported_runners=("airflow",),
        ),
        CompatibilityIssue(
            field_path="global_retries[0].jitter",
            runner="airflow",
            runtime_version="2.10",
            required_min_version="3.0",
            supported_runners=("airflow",),
        ),
    ]


def test_dynamic_bindings_deduplicate_nested_static_map_and_indexed_fields(
    synthetic_schema: SyntheticSchema,
) -> None:
    """Verifies dynamic_bindings deduplicates against static nested fields."""
    msg = synthetic_schema.root_cls(
        airflow_only=synthetic_schema.parent_a_cls(
            v3_flag="direct",
            named_retries={
                "primary": synthetic_schema.shared_retry_cls(jitter=True)
            },
            dynamic_bindings={
                "v3Flag": "parameters.flag",
                "named_retries.primary.jitter": "parameters.jitter",
            },
        ),
        global_retries=[synthetic_schema.shared_retry_cls(jitter=True)],
        dynamic_bindings={
            "global_retries[0].jitter": "parameters.global_jitter",
        },
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner="airflow", runtime_version="2.10"
    )

    assert issues == [
        CompatibilityIssue(
            field_path="airflow_only.v3_flag",
            runner="airflow",
            runtime_version="2.10",
            required_min_version="3.0",
            supported_runners=("airflow",),
        ),
        CompatibilityIssue(
            field_path="airflow_only.named_retries['primary'].jitter",
            runner="airflow",
            runtime_version="2.10",
            required_min_version="3.0",
            supported_runners=("airflow",),
        ),
        CompatibilityIssue(
            field_path="global_retries[0].jitter",
            runner="airflow",
            runtime_version="2.10",
            required_min_version="3.0",
            supported_runners=("airflow",),
        ),
    ]


@pytest.mark.parametrize(
    "include_static_fields",
    [False, True],
    ids=["bindings-only", "also-statically-populated"],
)
def test_dynamic_bindings_untagged_root_targets_fail_and_deduplicate(
    synthetic_schema: SyntheticSchema,
    include_static_fields: bool,
) -> None:
    """Verifies untagged root bindings fail and dedupe with static fields."""
    kwargs: dict[str, Any] = {
        "dynamic_bindings": {
            "universal": "parameters.ok",
            "untagged_field": "parameters.bad_scalar",
            "untagged_submessage.jitter": "parameters.bad_submessage",
        }
    }
    if include_static_fields:
        kwargs["untagged_field"] = "direct"
        kwargs["untagged_submessage"] = synthetic_schema.shared_retry_cls(
            retries=1
        )
    msg = synthetic_schema.root_cls(**kwargs)

    issues = RunnerCompatibilityValidator.validate(
        msg, runner="airflow", runtime_version="2.10"
    )

    assert issues == [
        CompatibilityIssue(
            field_path="untagged_field",
            runner="airflow",
            runtime_version="2.10",
            required_min_version=None,
            supported_runners=(),
        ),
        CompatibilityIssue(
            field_path="untagged_submessage",
            runner="airflow",
            runtime_version="2.10",
            required_min_version=None,
            supported_runners=(),
        ),
    ]


@pytest.mark.parametrize(
    ("runner", "runtime_version", "expected_issues"),
    [
        (
            "other_runner",
            None,
            [
                CompatibilityIssue(
                    field_path="dynamic_bindings",
                    runner="other_runner",
                    runtime_version=None,
                    required_min_version=None,
                    supported_runners=("airflow",),
                )
            ],
        ),
        (
            "airflow",
            "2.8",
            [
                CompatibilityIssue(
                    field_path="dynamic_bindings",
                    runner="airflow",
                    runtime_version="2.8",
                    required_min_version="2.9",
                    supported_runners=("airflow",),
                )
            ],
        ),
        (
            "airflow",
            "2.10",
            [
                CompatibilityIssue(
                    field_path=(
                        "defaults.retry_policy.exponential_backoff.multiplier"
                    ),
                    runner="airflow",
                    runtime_version="2.10",
                    required_min_version="3.3",
                    supported_runners=("airflow",),
                )
            ],
        ),
        ("airflow", "3.3", []),
    ],
    ids=[
        "unsupported-runner-prunes",
        "below-bindings-min-version-prunes",
        "below-target-min-version",
        "meets-target-min-version",
    ],
)
def test_root_dynamic_bindings_enforces_field_and_target_compatibility(
    runner: str,
    runtime_version: str | None,
    expected_issues: list[CompatibilityIssue],
) -> None:
    """Verifies root dynamic_bindings prunes early and checks target rules."""
    pipeline = orchestration_pipeline_pb2.OrchestrationPipeline(
        dynamic_bindings={
            "defaults.retry_policy.exponential_backoff.multiplier": (
                "parameters.multiplier"
            ),
        }
    )

    issues = RunnerCompatibilityValidator.validate(
        pipeline, runner=runner, runtime_version=runtime_version
    )

    assert issues == expected_issues


def test_dynamic_bindings_inherit_and_narrow_ancestor_runners(
    synthetic_schema: SyntheticSchema,
) -> None:
    """Verifies dynamic_bindings paths inherit and narrow ancestor runners."""
    msg = synthetic_schema.root_cls(
        dynamic_bindings={
            "airflow_only.label": "parameters.label",
            "global_retries[0].retries": "parameters.retries",
            "airflow_only.retry.cross_runner_v3": "parameters.flag",
        }
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner="airflow", runtime_version="2.10"
    )

    assert issues == [
        CompatibilityIssue(
            field_path="airflow_only.retry.cross_runner_v3",
            runner="airflow",
            runtime_version="2.10",
            required_min_version="3.0",
            supported_runners=("airflow",),
        )
    ]


def test_dynamic_bindings_rejects_unsupported_runner_target(
    synthetic_schema: SyntheticSchema,
) -> None:
    """Verifies dynamic_bindings reports unsupported target runner cleanly."""
    msg = synthetic_schema.root_cls(
        dynamic_bindings={"airflow_only.label": "parameters.label"}
    )

    issues = RunnerCompatibilityValidator.validate(msg, runner="runner_b")

    assert issues == [
        CompatibilityIssue(
            field_path="airflow_only",
            runner="runner_b",
            runtime_version=None,
            required_min_version=None,
            supported_runners=("airflow",),
        )
    ]


def test_dynamic_bindings_non_string_map_stops_without_duplicate_issue(
    synthetic_schema: SyntheticSchema,
) -> None:
    """Verifies non-string maps stop binding traversal without duplicates."""
    msg = synthetic_schema.root_cls(
        airflow_only=synthetic_schema.parent_a_cls(
            int_retries={1: synthetic_schema.shared_retry_cls(jitter=True)},
            dynamic_bindings={"int_retries.1.jitter": "parameters.jitter"},
        )
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner="airflow", runtime_version="2.10"
    )

    assert issues == [
        CompatibilityIssue(
            field_path="airflow_only.int_retries[1].jitter",
            runner="airflow",
            runtime_version="2.10",
            required_min_version="3.0",
            supported_runners=("airflow",),
        )
    ]


def test_dynamic_bindings_keeps_parent_runners_when_bindings_field_is_narrower(
    synthetic_schema: SyntheticSchema,
) -> None:
    """Verifies sibling bindings inherit parent runners, not bindings rules."""
    msg = synthetic_schema.root_cls(
        multi_runner=synthetic_schema.parent_b_cls(
            dynamic_bindings={"airflow_only_flag": "parameters.flag"}
        )
    )

    issues = RunnerCompatibilityValidator.validate(msg, runner="runner_b")

    assert issues == [
        CompatibilityIssue(
            field_path="multi_runner.airflow_only_flag",
            runner="runner_b",
            runtime_version=None,
            required_min_version=None,
            supported_runners=("airflow",),
        )
    ]


@pytest.mark.parametrize(
    ("runner", "runtime_version", "required_min_version"),
    [
        ("airflow", "2.10", "3.0"),
        ("runner_b", None, None),
    ],
    ids=["below-min-version", "unsupported-runner"],
)
def test_dynamic_bindings_incompatible_repeated_field_stops_without_cascading(
    synthetic_schema: SyntheticSchema,
    runner: str,
    runtime_version: str | None,
    required_min_version: str | None,
) -> None:
    """Verifies incompatible repeated targets emit once across indexed paths."""
    msg = synthetic_schema.root_cls(
        dynamic_bindings={
            "v3_retries[0].jitter": "parameters.a",
            "v3_retries[1].jitter": "parameters.b",
        }
    )

    issues = RunnerCompatibilityValidator.validate(
        msg, runner=runner, runtime_version=runtime_version
    )

    assert issues == [
        CompatibilityIssue(
            field_path="v3_retries",
            runner=runner,
            runtime_version=runtime_version,
            required_min_version=required_min_version,
            supported_runners=("airflow",),
        )
    ]


@pytest.mark.parametrize(
    ("runtime_version", "expected_compatible"),
    [
        (None, True),
        ("2.11.1-build.23", False),
        ("3.0.0rc1", False),
        ("3.0", True),
        ("3.0.6+composer", True),
        ("3.1.7+composer", True),
        ("3.3.1+composer", True),
    ],
)
def test_event_trigger_requires_airflow_3_0(
    runtime_version: str | None,
    expected_compatible: bool,
) -> None:
    """Verifies event triggers require Airflow >= 3.0."""
    pipeline = orchestration_pipeline_pb2.OrchestrationPipeline(
        triggers=[
            orchestration_pipeline_pb2.Trigger(
                event_trigger=orchestration_pipeline_pb2.EventTrigger(
                    events=[
                        orchestration_pipeline_pb2.Event(
                            name="sales_order_received",
                            source=orchestration_pipeline_pb2.EventSource(
                                pubsub=orchestration_pipeline_pb2.PubSubTrigger(
                                    subscription="sales-orders-sub"
                                )
                            ),
                        )
                    ]
                )
            )
        ],
    )

    issues = RunnerCompatibilityValidator.validate(
        pipeline, runner="airflow", runtime_version=runtime_version
    )

    if expected_compatible:
        assert issues == []
    else:
        assert issues == [
            CompatibilityIssue(
                field_path="triggers[0].event_trigger",
                runner="airflow",
                runtime_version=runtime_version,
                required_min_version="3.0",
                supported_runners=("airflow",),
            )
        ]
