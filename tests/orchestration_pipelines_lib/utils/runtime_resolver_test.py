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
"""Unit tests for runtime context, dynamic binding resolution, and mixin."""

from __future__ import annotations

import base64
import copy
import dataclasses
import datetime
import enum
import json
import types
from typing import Any, NamedTuple

import pytest
import yaml
from google.auth import credentials as auth_credentials
from google.cloud import dataproc_v1, storage

from orchestration_pipelines_lib import api
from orchestration_pipelines_lib.internal_models import (
    actions as internal_actions,
)
from orchestration_pipelines_lib.internal_models import (
    pipeline as internal_pipeline,
)
from orchestration_pipelines_lib.internal_models import (
    triggers as internal_triggers,
)
from orchestration_pipelines_lib.internal_models.converters import (
    v1_model_converter,
)
from orchestration_pipelines_lib.utils import (
    dict_utils,
    file_manager,
    runtime_resolver,
    sql_validator,
    versioned_file_manager,
)
from orchestration_pipelines_lib.utils.metrics import (
    ActionExecutionEngine,
    ActionExecutionType,
)
from orchestration_pipelines_lib.utils.runtime_resolver import (
    AirflowSkipException,
)
from orchestration_pipelines_models.pipeline_v1_model import (
    orchestration_pipeline_builder,
)
from orchestration_pipelines_models.pipeline_v1_model.protos import (
    orchestration_pipeline_pb2,
)
from tests.conftest import IS_AIRFLOW_2


def _make_ctx(
    conf: dict[str, Any] | None = None,
    xcom_map: dict[str, Any] | None = None,
    **extra: Any,
) -> dict[str, Any]:
    dag_run = types.SimpleNamespace(
        run_id="run_2026_01",
        logical_date=datetime.datetime(
            2026, 10, 22, 12, 0, 0, tzinfo=datetime.UTC
        ),
        conf=conf or {},
    )
    data = xcom_map or {}
    ti = types.SimpleNamespace(
        xcom_pull=lambda task_ids=None, key=None: data.get(task_ids)
    )
    return {"dag_run": dag_run, "ti": ti, "params": {}, **extra}


def _build_pipeline(
    raw_yaml: str,
    data_root: str = ".",
    fm: file_manager.FileManager | None = None,
) -> internal_pipeline.PipelineModel:
    spec = {
        "modelVersion": "1.0",
        "pipelineId": "test_pipe",
        "owner": "test-owner",
        "runner": "airflow",
        "defaults": {"projectId": "p", "location": "us-central1"},
        **yaml.safe_load(raw_yaml),
    }
    proto = orchestration_pipeline_builder.OrchestrationPipelineBuilder.build(
        spec
    )
    mgr = fm or file_manager.FileManager(
        gcs_client=storage.Client(
            project="p", credentials=auth_credentials.AnonymousCredentials()
        ),
        data_root=data_root,
    )
    return v1_model_converter.ConverterV1ToInternal(
        mgr
    ).convert_to_internal_model(proto)


def _sample_pipeline() -> Any:
    return types.SimpleNamespace(
        parameters={
            "num": internal_pipeline.ParameterModel(type="number", default=5),
            "flag": internal_pipeline.ParameterModel(
                type="boolean", default=False
            ),
            "tags": internal_pipeline.ParameterModel(
                type="array", default=["a"]
            ),
        }
    )


def test_coerce_to_engine_str_and_indexed_proto_path():
    assert dict_utils.coerce_to_engine_str(True) == "true"
    assert dict_utils.coerce_to_engine_str(False) == "false"
    assert dict_utils.coerce_to_engine_str(["a", 2]) == '["a", 2]'
    assert dict_utils.coerce_to_engine_str(42) == "42"
    with pytest.raises(TypeError, match="null"):
        dict_utils.coerce_to_engine_str(None)

    dbt_msg = orchestration_pipeline_pb2.DbtFrameworkSpec(
        invocations=[
            orchestration_pipeline_pb2.DbtInvocation(
                command="run", target="dev"
            )
        ]
    )
    dict_utils.set_proto_path(dbt_msg, "invocations[0].target", "prod")
    assert dbt_msg.invocations[0].target == "prod"


def test_build_cel_eval_context_merges_sources_and_pulls_selective_xcoms():
    pulled: list[Any] = []
    dag = types.SimpleNamespace(
        task_dict={
            "skipped_up": 1,
            "dp_step.dp_step_submit_job": 1,
            "dts_up.dts_up_start": 1,
            "dts_up.dts_up_sensor": 1,
            "unused_dep": 1,
        }
    )
    op = types.SimpleNamespace(
        dag=dag,
        _op_pipeline_model=_sample_pipeline(),
        _op_action_model=types.SimpleNamespace(
            depends_on=["skipped_up", "dp_step", "dts_up", "unused_dep"],
            run_if="has(outputs.skipped_up) || outputs.dp_step.value.rows > 0",
            dynamic_bindings={"params.x": "outputs.dts_up.metadata.run_state"},
        ),
    )
    ev1 = types.SimpleNamespace(timestamp=None, extra={"tags": ["old"]})
    ev2 = types.SimpleNamespace(
        timestamp=datetime.datetime(2026, 10, 22, 11, tzinfo=datetime.UTC),
        extra={"params": {"tags": ("x", 2.0)}},
    )
    xcoms = {
        "skipped_up": None,
        "dp_step.dp_step_submit_job": {"value": {"rows": 3}, "metadata": {}},
        "dts_up.dts_up_sensor": {
            "value": None,
            "metadata": {"run_state": "SUCCEEDED"},
        },
        "dts_up.dts_up_start": "must_not_be_pulled",
        "unused_dep": {"value": "must_not_be_pulled", "metadata": {}},
    }
    ctx = _make_ctx(
        conf={"num": 12.0, "flag": True, "undeclared_key": "ignored"},
        triggering_asset_events={"gs://bkt/in": [ev2, ev1]},
    )
    ctx["ti"].xcom_pull = lambda task_ids=None, key=None: (
        pulled.append(task_ids) or xcoms.get(task_ids)
    )
    eval_ctx = runtime_resolver.build_cel_eval_context(op, ctx)

    assert set(pulled) == {
        "skipped_up",
        "dp_step.dp_step_submit_job",
        "dts_up.dts_up_sensor",
    }
    assert eval_ctx["parameters"] == {"num": 12, "flag": True, "tags": ["x", 2]}
    assert type(eval_ctx["parameters"]["num"]) is int
    assert eval_ctx["run"] == {
        "id": "run_2026_01",
        "trigger_time": "2026-10-22T12:00:00Z",
        "trigger_date": "2026-10-22",
    }
    assert eval_ctx["outputs"] == {
        "dp_step": {"value": {"rows": 3}, "metadata": {}},
        "dts_up": {"value": None, "metadata": {"run_state": "SUCCEEDED"}},
    }


@pytest.mark.parametrize(
    "bad_conf",
    [{"num": True}, {"num": None}, {"num": float("nan")}, {"tags": [{"k": 1}]}],
)
def test_build_cel_eval_context_rejects_invalid_param_types(bad_conf):
    op = types.SimpleNamespace(_op_pipeline_model=_sample_pipeline())
    with pytest.raises(TypeError):
        runtime_resolver.build_cel_eval_context(op, _make_ctx(conf=bad_conf))


def test_internal_models_stay_pure_and_deepcopy_safe(tmp_path):
    internal = _build_pipeline(
        """
        defaults: {projectId: "${parameters.proj}", location: us-central1}
        parameters: {proj: {type: string, default: p1}}
        actions:
          - sql:
              name: q1
              query: {inline: "SELECT 1"}
              engine: {bigquery: {location: US}}
        """,
        data_root=str(tmp_path),
    )
    as_dict = dataclasses.asdict(internal)
    assert not any(k.startswith("_") for k in as_dict)
    assert not any(k.startswith("_") for k in as_dict["actions"][0])
    assert copy.deepcopy(internal) == internal


def test_merge_rendered_sync_kwargs_and_filter_airflow_params():
    op = types.SimpleNamespace(
        location="EU",
        config={
            "extra_key": "keep-me",
            "labels": {"env": "rendered-prod", "run": ""},
            "items": ["rendered-ds", ""],
        },
    )
    base_kw = {
        "location": "{{ var.value.loc }}",
        "config": {
            "labels": {"env": "{{ var.value.env }}", "run": ""},
            "items": ["{{ ds }}", ""],
        },
    }
    resolved_kw = {
        "location": "{{ var.value.loc }}",
        "config": {
            "labels": {"run": "r-1", "env": "{{ var.value.env }}"},
            "items": ["{{ ds }}", "dyn-item"],
        },
    }
    runtime_resolver.sync_operator_kwargs(op, base_kw, resolved_kw)
    assert op.location == "EU"
    assert op.config == {
        "extra_key": "keep-me",
        "labels": {"env": "rendered-prod", "run": "r-1"},
        "items": ["rendered-ds", "dyn-item"],
    }
    assert list(op.config["labels"]) == ["env", "run"]

    filtered = runtime_resolver.filter_airflow_task_params(
        {"task_id": "bad", "trigger_rule": "always", "_priv": 1, "cmd": "ok"}
    )
    assert filtered == {"cmd": "ok"}


def test_apply_dynamic_bindings_defaults_filtering_and_python_sync(tmp_path):
    (tmp_path / "helper.py").write_text("def fn(): pass\n", encoding="utf-8")
    pipeline = _build_pipeline(
        """
        defaults:
          projectId: "${parameters.proj}"
          location: "${parameters.loc}"
          retryPolicy:
            maxRetries: 3
            fixedDelay: {retryDelay: "30s"}
        parameters:
          proj: {type: string, default: dyn-proj}
          loc: {type: string, default: europe-west1}
          batch_sz: {type: number, default: 50}
        actions:
          - python:
              name: py_step
              mainFilePath: helper.py
              pythonCallable: fn
              opKwargs:
                static_dt: "{{ ds }}"
                size: "${parameters.batch_sz}"
              engine: {local: {}}
          - sql:
              name: bq_step
              query: {inline: "SELECT 1"}
              engine: {bigquery: {location: "{{ var.value.bq_loc }}"}}
          - dataIngestion:
              name: dts_step
              bigqueryDts:
                transferConfigId: cfg_1
        """,
        data_root=str(tmp_path),
    )
    r_ctx = runtime_resolver.build_runtime_pipeline_context(pipeline)
    py_act, bq_act, dts_act = pipeline.actions

    # Local Python skips GCP defaults; GCP/DTS actions consume project_id and location.
    assert runtime_resolver._applicable_defaults_bindings(r_ctx, py_act) == []
    assert {
        k
        for k, _ in runtime_resolver._applicable_defaults_bindings(
            r_ctx, dts_act
        )
    } == {"defaults.project_id", "defaults.location"}

    def _builder(op, act, dflt, **_):
        if act.name == "py_step":
            return {"op_kwargs": dict(act.config.op_kwargs or {})}
        return {
            "project_id": dflt.cloudDefault.project,
            "location": act.config.location,
        }

    py_op = types.SimpleNamespace(
        task_id="py_step",
        dag=types.SimpleNamespace(
            template_searchpath=[str(tmp_path)], doc_md="{}", task_dict={}
        ),
        op_kwargs={"static_dt": "2026-10-22", "size": ""},
        hook="stale-hook",
        _op_action_model=copy.deepcopy(py_act),
        _op_pipeline_model=r_ctx,
        _op_kwargs_builder=_builder,
    )
    ctx = _make_ctx(conf={"batch_sz": 120})
    runtime_resolver.apply_dynamic_bindings(
        py_op, runtime_resolver.build_cel_eval_context(py_op, ctx)
    )
    assert py_op.op_kwargs == {"static_dt": "2026-10-22", "size": 120}
    assert py_op._op_action_model.config.op_kwargs == {
        "static_dt": "2026-10-22",
        "size": 120,
    }
    assert "hook" not in py_op.__dict__

    bq_op = types.SimpleNamespace(
        task_id="bq_step",
        dag=py_op.dag,
        project_id="",
        location="EU",
        _op_action_model=copy.deepcopy(bq_act),
        _op_pipeline_model=r_ctx,
        _op_kwargs_builder=_builder,
    )
    runtime_resolver.apply_dynamic_bindings(
        bq_op, runtime_resolver.build_cel_eval_context(bq_op, ctx)
    )
    assert (bq_op.project_id, bq_op.location) == ("dyn-proj", "EU")

    with pytest.raises(ValueError, match="project_id"):
        bad_ctx = _make_ctx(conf={"proj": ""})
        runtime_resolver.apply_dynamic_bindings(
            bq_op, runtime_resolver.build_cel_eval_context(bq_op, bad_ctx)
        )


def test_reconvert_action_versioned_profiles_and_static_reuse(
    tmp_path, monkeypatch, caplog
):
    monkeypatch.setattr(runtime_resolver, "_default_kwargs_builder", None)
    monkeypatch.setattr(
        file_manager.FileManager, "get_blob_reference", lambda _self, p: p
    )
    bundle_dir = tmp_path / "bundle1" / "versions" / "v1"
    bundle_dir.mkdir(parents=True)
    (bundle_dir / "prof_a.yaml").write_text(
        "definition: {runtimeConfig: {version: '2.2'}}",
        encoding="utf-8",
    )
    (bundle_dir / "prof_b.yaml").write_text(
        "definition: {runtimeConfig: {version: '2.3'}}",
        encoding="utf-8",
    )
    vfm = versioned_file_manager.VersionedFileManager(
        pipeline_id="test_pipe",
        current_version="v1",
        bundle_id="bundle1",
        local_data_root=str(tmp_path),
    )
    pipeline = _build_pipeline(
        """
        parameters:
          prof: {type: string, default: prof_b.yaml}
          reg: {type: string, default: us-east1}
        actions:
          - notebook:
              name: nb_dyn_prof
              mainFilePath: gs://code-bkt/job.ipynb
              stagingBucket: stage-bkt
              engine:
                dataprocServerless:
                  resourceProfile: {path: "${parameters.prof}"}
          - notebook:
              name: nb_static_prof
              mainFilePath: gs://code-bkt/job.ipynb
              stagingBucket: stage-bkt
              params: {resource_profile_name: "${parameters.reg}"}
              engine:
                dataprocServerless:
                  location: "${parameters.reg}"
                  resourceProfile: {path: prof_a.yaml}
        """,
        data_root=str(tmp_path),
        fm=vfm,
    )
    doc = json.dumps(
        {"op_bundle": "bundle1", "op_version": "v1", "op_pipeline": "test_pipe"}
    )
    r_ctx = runtime_resolver.build_runtime_pipeline_context(pipeline)
    dyn_op = types.SimpleNamespace(
        task_id="nb_dyn_prof",
        dag=types.SimpleNamespace(
            template_searchpath=[str(tmp_path)], doc_md=doc, task_dict={}
        ),
        _op_action_model=copy.deepcopy(pipeline.actions[0]),
        _op_pipeline_model=r_ctx,
    )
    with caplog.at_level("WARNING"):
        runtime_resolver.apply_dynamic_bindings(
            dyn_op, runtime_resolver.build_cel_eval_context(dyn_op, _make_ctx())
        )
    assert "No operator kwargs builder registered" in caplog.text
    assert (
        dyn_op._op_action_model.config.resource_profile.runtime_config[
            "version"
        ]
        == "2.3"
    )

    # Delete prof_a.yaml on disk to prove static resourceProfile is reused
    # without I/O even when an unrelated param key contains "resource_profile".
    (bundle_dir / "prof_a.yaml").unlink()
    stat_op = types.SimpleNamespace(
        task_id="nb_static_prof",
        dag=dyn_op.dag,
        _op_action_model=copy.deepcopy(pipeline.actions[1]),
        _op_pipeline_model=r_ctx,
    )
    runtime_resolver.apply_dynamic_bindings(
        stat_op, runtime_resolver.build_cel_eval_context(stat_op, _make_ctx())
    )
    assert stat_op._op_action_model.region == "us-east1"
    assert stat_op._op_action_model.params == {
        "resource_profile_name": "us-east1"
    }
    assert (
        stat_op._op_action_model.config.resource_profile.runtime_config[
            "version"
        ]
        == "2.2"
    )


def test_reconvert_action_rejects_resource_profile_path_traversal(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(runtime_resolver, "_default_kwargs_builder", None)
    monkeypatch.setattr(
        file_manager.FileManager, "get_blob_reference", lambda _self, p: p
    )
    monkeypatch.delenv("GCS_BUCKET", raising=False)
    root = tmp_path / "dags"
    root.mkdir()
    outside = tmp_path / "outside.yaml"
    outside.write_text(
        "definition: {runtimeConfig: {version: '9.9'}}", encoding="utf-8"
    )
    (root / "escape_link.yaml").symlink_to(outside)

    pipeline = _build_pipeline(
        """
        parameters: {prof: {type: string, default: prof.yaml}}
        actions:
          - notebook:
              name: nb_path
              mainFilePath: gs://code-bkt/job.ipynb
              stagingBucket: stage-bkt
              engine: {dataprocServerless: {resourceProfile: {path: "${parameters.prof}"}}}
          - sql:
              name: gce_ext
              query: {inline: "SELECT 1"}
              engine:
                dataprocOnGce:
                  ephemeralCluster:
                    clusterName: c1
                    resourceProfile: {externalConfigPath: "${parameters.prof}"}
        """,
        data_root=str(root),
    )
    r_ctx = runtime_resolver.build_runtime_pipeline_context(pipeline)
    dag = types.SimpleNamespace(
        template_searchpath=str(root), doc_md="{}", task_dict={}
    )

    def _apply(act: Any, prof: str) -> Any:
        op = types.SimpleNamespace(
            task_id=act.name,
            dag=dag,
            _op_action_model=copy.deepcopy(act),
            _op_pipeline_model=r_ctx,
        )
        runtime_resolver.apply_dynamic_bindings(
            op,
            runtime_resolver.build_cel_eval_context(
                op, _make_ctx(conf={"prof": prof})
            ),
        )
        return op

    for act in pipeline.actions:
        for bad in (
            "../outside.yaml",
            "/etc/passwd",
            "escape_link.yaml",
            "gs://any-bucket/prof.yaml",
        ):
            with pytest.raises(
                file_manager.OrchestrationPipelinesInvalidPathError
            ):
                _apply(act, bad)

    monkeypatch.setenv("GCS_BUCKET", "allowed-bkt")
    for bad_gcs in (
        "gs://other-bkt/prof.yaml",
        "gs://allowed-bkt/../secret.yaml",
    ):
        with pytest.raises(file_manager.OrchestrationPipelinesInvalidPathError):
            _apply(pipeline.actions[0], bad_gcs)

    monkeypatch.setattr(
        file_manager.FileManager,
        "read",
        lambda _self, _p: "definition: {runtimeConfig: {version: '2.4'}}",
    )
    ok_op = _apply(pipeline.actions[0], "gs://allowed-bkt/profiles/ok.yaml")
    assert (
        ok_op._op_action_model.config.resource_profile.runtime_config["version"]
        == "2.4"
    )
    for sp in (str(root), iter([str(root)])):
        fm = runtime_resolver._build_runtime_file_manager(
            types.SimpleNamespace(
                dag=types.SimpleNamespace(template_searchpath=sp, doc_md=None)
            )
        )
        assert fm._data_root == str(root)


def test_apply_bindings_idempotent_preserves_static_retry_and_deferred_resume(
    tmp_path,
):
    (tmp_path / "job.py").write_text("def run(): pass\n", encoding="utf-8")
    pipeline = _build_pipeline(
        """
        defaults: {projectId: p, location: us-central1, retryPolicy: {maxRetries: 3}}
        parameters:
          should_run: {type: boolean, default: true}
          batch_sz: {type: number, default: 10}
        actions:
          - python:
              name: py_def
              mainFilePath: job.py
              pythonCallable: run
              runIf: "${parameters.should_run}"
              opKwargs: {static_dt: "{{ ds }}", size: "${parameters.batch_sz}"}
              engine: {local: {}}
        """,
        data_root=str(tmp_path),
    )
    r_ctx = runtime_resolver.build_runtime_pipeline_context(pipeline)
    builder_calls = 0

    def _builder(_op, act, _dflt, **_):
        nonlocal builder_calls
        builder_calls += 1
        return {"op_kwargs": dict(act.config.op_kwargs or {})}

    class _Base:
        def resume_execution(self, next_method, next_kwargs, context):
            return {**(next_kwargs or {}), "op_kwargs": dict(self.op_kwargs)}

    class _Op(runtime_resolver.RuntimeResolutionMixin, _Base):
        task_id = "py_def"

        def __init__(self) -> None:
            self.dag = types.SimpleNamespace(
                template_searchpath=str(tmp_path), doc_md="{}", task_dict={}
            )
            self.op_kwargs = {"static_dt": "2026-10-22", "size": ""}
            self._op_pipeline_model = r_ctx
            self._op_action_model = copy.deepcopy(pipeline.actions[0])
            self._op_kwargs_builder = _builder

    # Direct re-application preserves Jinja-rendered op_kwargs and static retryPolicy.
    op = _Op()
    eval_ctx = runtime_resolver.build_cel_eval_context(
        op, _make_ctx(conf={"batch_sz": 42})
    )
    runtime_resolver.apply_dynamic_bindings(op, eval_ctx)
    runtime_resolver.apply_dynamic_bindings(op, eval_ctx)
    assert op.op_kwargs == {"static_dt": "2026-10-22", "size": 42}
    assert op._op_action_model.retry_policy.max_retries == 3

    # AF2 (ti.next_method) and AF3 (ti._ti_context_from_server.next_method):
    # pre_execute skips run_if on resume and resume_execution skips re-binding.
    for ti_attr, ti_val in (
        ("next_method", "execute_complete"),
        (
            "_ti_context_from_server",
            types.SimpleNamespace(next_method="execute_complete"),
        ),
    ):
        builder_calls = 0
        resumed_op = _Op()
        ctx = _make_ctx(conf={"should_run": False, "batch_sz": 99})
        setattr(ctx["ti"], ti_attr, ti_val)
        resumed_op.pre_execute(ctx)
        res = resumed_op.resume_execution(
            "execute_complete", {"event": "ok"}, ctx
        )
        assert builder_calls == 2
        assert res == {
            "value": {
                "event": "ok",
                "op_kwargs": {"static_dt": "2026-10-22", "size": 99},
            },
            "metadata": {},
        }


def test_runtime_resolution_mixin_run_if_and_output_wrapping(caplog):
    pushed: dict[str, Any] = {}
    pre_calls: list[Any] = []
    defer_exc = type("TaskDeferred", (Exception,), {})

    class _BaseOp:
        mode = "ok"
        task_id = "py_task"
        doc: str | None = None

        def pre_execute(self, context: Any) -> None:
            pre_calls.append(self.doc)

        def execute(self, context: Any) -> Any:
            if self.mode == "fail":
                raise RuntimeError("boom")
            if self.mode == "skip":
                raise AirflowSkipException("inner skip")
            if self.mode == "trigger":
                raise type("DagRunTriggerException", (Exception,), {})()
            return {"ok": True}

        def execute_complete(self, context: Any, event: Any = None) -> Any:
            if self.mode == "fail":
                raise RuntimeError("resume boom")
            if self.mode == "defer":
                raise defer_exc()
            return {"resumed": event, "doc": self.doc}

        def resume_execution(
            self, next_method: str, next_kwargs: Any, context: Any
        ) -> Any:
            return getattr(self, next_method)(
                context=context, **(next_kwargs or {})
            )

    class _WrappedOp(runtime_resolver.RuntimeResolutionMixin, _BaseOp):
        pass

    bare_op = _WrappedOp()
    bare_op.pre_execute(_make_ctx())
    assert bare_op.execute(_make_ctx()) == {"ok": True}
    assert pre_calls == [None]
    pre_calls.clear()

    static_op = _WrappedOp()
    static_op._op_pipeline_model = _sample_pipeline()
    static_op._op_action_model = types.SimpleNamespace(
        name="static_task", type="script", depends_on=["up_task"]
    )
    static_ctx = _make_ctx(conf={"num": 8.0})
    static_ctx["ti"].xcom_pull = lambda **_: (_ for _ in ()).throw(
        AssertionError("xcom_pull should not be called for static tasks")
    )
    static_op.pre_execute(static_ctx)
    assert pre_calls == [None]
    pre_calls.clear()

    op = _WrappedOp()
    op._op_pipeline_model = _sample_pipeline()
    op._op_action_model = types.SimpleNamespace(
        name="py_task", type="script", run_if="parameters.flag"
    )

    with pytest.raises(AirflowSkipException, match="run_if"):
        op.pre_execute(_make_ctx(conf={"flag": False}))
    assert pre_calls == []

    op._op_action_model.run_if = "parameters.num"
    with pytest.raises(TypeError, match="must evaluate to bool"):
        op.pre_execute(_make_ctx())

    op._op_action_model.run_if = "parameters.flag"
    run_ctx = _make_ctx(conf={"flag": True})
    run_ctx["ti"].xcom_push = lambda key, value: pushed.__setitem__(key, value)
    op.pre_execute(run_ctx)
    assert op.execute(run_ctx) == {"value": {"ok": True}, "metadata": {}}

    for mode, exc_match in (("skip", "inner skip"), ("trigger", None)):
        op.mode = mode
        with pytest.raises(Exception, match=exc_match):
            op.execute(run_ctx)
        assert not pushed

    op.mode = "fail"
    with pytest.raises(RuntimeError, match="boom"):
        op.execute(run_ctx)
    assert pushed["return_value"] == {"value": None, "metadata": {}}
    pushed.clear()

    dyn_pipeline = _build_pipeline(
        """
        parameters: {doc_val: {type: string, default: restored-doc}}
        actions:
          - airflowTask:
              name: af_def
              operatorClass: airflow.operators.empty.EmptyOperator
              params: {doc: "${parameters.doc_val}"}
        """
    )
    prev_builder = runtime_resolver._default_kwargs_builder
    runtime_resolver.register_operator_kwargs_builder(
        lambda _op, act, _dflt, **_: (
            runtime_resolver.filter_airflow_task_params(act.params)
        )
    )
    try:
        fresh_op = _WrappedOp()
        fresh_op._op_pipeline_model = (
            runtime_resolver.build_runtime_pipeline_context(dyn_pipeline)
        )
        fresh_op._op_action_model = dyn_pipeline.actions[0]
        assert fresh_op.resume_execution(
            "execute_complete", {"event": 7}, run_ctx
        ) == {"value": {"resumed": 7, "doc": "restored-doc"}, "metadata": {}}

        fresh_op.mode = "defer"
        with pytest.raises(defer_exc):
            fresh_op.resume_execution("execute_complete", {"event": 7}, run_ctx)
        assert not pushed

        fresh_op.mode = "fail"
        with pytest.raises(RuntimeError, match="resume boom"):
            fresh_op.resume_execution("execute_complete", {"event": 7}, run_ctx)
        assert pushed["return_value"] == {"value": None, "metadata": {}}

        def _broken_push(**_: Any) -> None:
            raise OSError("db down")

        run_ctx["ti"].xcom_push = _broken_push
        with pytest.raises(RuntimeError, match="resume boom"):
            fresh_op.resume_execution("execute_complete", {"event": 7}, run_ctx)
        assert "Failed to push failure metadata XCom" in caplog.text
    finally:
        runtime_resolver.register_operator_kwargs_builder(prev_builder)


def test_extract_asset_event_params_skips_non_dataset_runs_and_guards_errors(
    caplog,
):
    """Tests run_type unwrapping, lazy proxy guards, and parameterless skip."""

    class _RunType(str, enum.Enum):
        # Deliberately include 'dataset' in member name to verify `.value` is used.
        DATASET_NAMED_MANUAL = "manual"
        DATASET_TRIGGERED = "dataset_triggered"

    class _ExplodingProxy:
        def __bool__(self) -> bool:
            raise RuntimeError("session.merge on dirty dag_run")

        @property
        def __class__(self) -> type:  # type: ignore[override]
            raise RuntimeError("session.merge on dirty dag_run")

    class _DetachedDagRun:
        @property
        def run_type(self) -> str:
            raise RuntimeError("detached DagRun instance")

    manual_run = types.SimpleNamespace(run_type=_RunType.DATASET_NAMED_MANUAL)
    scheduled_run = types.SimpleNamespace(run_type="scheduled")
    dataset_run = types.SimpleNamespace(run_type=_RunType.DATASET_TRIGGERED)
    asset_run = types.SimpleNamespace(run_type="asset_triggered")

    asset_proxy_ctx = {"triggering_asset_events": _ExplodingProxy()}
    dataset_proxy_ctx = {"triggering_dataset_events": _ExplodingProxy()}

    for run in (manual_run, scheduled_run):
        for proxy_ctx in (asset_proxy_ctx, dataset_proxy_ctx):
            assert (
                runtime_resolver._extract_asset_event_params(proxy_ctx, run)
                == {}
            )

    for unknown_run in (None, _DetachedDagRun()):
        for proxy_ctx in (asset_proxy_ctx, dataset_proxy_ctx):
            caplog.clear()
            with caplog.at_level("WARNING"):
                assert (
                    runtime_resolver._extract_asset_event_params(
                        proxy_ctx, unknown_run
                    )
                    == {}
                )
            assert "Could not read triggering asset/dataset events" in (
                caplog.text
            )

    with pytest.raises(RuntimeError, match="session.merge"):
        runtime_resolver._extract_asset_event_params(
            dataset_proxy_ctx, dataset_run
        )

    event = types.SimpleNamespace(timestamp=1, extra={"params": {"num": 42}})
    assert runtime_resolver._extract_asset_event_params(
        {"triggering_asset_events": {"asset://a": [event]}}, asset_run
    ) == {"num": 42}

    # End-to-end via build_cel_eval_context: parameterless pipelines, manual runs,
    # and missing dag_run must not fail on lazy event proxies.
    parameterless_op = types.SimpleNamespace(
        _op_pipeline_model=types.SimpleNamespace(parameters={})
    )
    assert (
        runtime_resolver.build_cel_eval_context(
            parameterless_op,
            {"dag_run": dataset_run, **dataset_proxy_ctx},
        )["parameters"]
        == {}
    )

    parameterized_op = types.SimpleNamespace(
        _op_pipeline_model=_sample_pipeline()
    )
    assert (
        runtime_resolver.build_cel_eval_context(
            parameterized_op,
            {"dag_run": manual_run, **asset_proxy_ctx},
        )["parameters"]["num"]
        == 5
    )
    with caplog.at_level("WARNING"):
        assert (
            runtime_resolver.build_cel_eval_context(
                parameterized_op, dataset_proxy_ctx
            )["parameters"]["num"]
            == 5
        )


@pytest.mark.parametrize(
    ("dest", "bad_part"),
    [
        (
            {"projectId": None, "datasetId": "my_ds", "tableId": "orders"},
            "projectId",
        ),
        (
            {"projectId": "my-proj", "datasetId": 123, "tableId": "orders"},
            "datasetId",
        ),
        (
            {"projectId": "my-proj", "datasetId": "my_ds"},
            "tableId",
        ),
        (
            {
                "projectId": "my-proj",
                "datasetId": "{{ ds }}",
                "tableId": "orders",
            },
            "datasetId",
        ),
        (
            {
                "projectId": "my-proj",
                "datasetId": "{% if x %}a{% endif %}",
                "tableId": "orders",
            },
            "datasetId",
        ),
        (
            {
                "projectId": "my-proj",
                "datasetId": "{# c #}ds",
                "tableId": "orders",
            },
            "datasetId",
        ),
        (
            {
                "projectId": "example.com:short",
                "datasetId": "my_ds",
                "tableId": "orders",
            },
            "projectId",
        ),
        (
            {
                "projectId": "-bad.com:my-proj",
                "datasetId": "my_ds",
                "tableId": "orders",
            },
            "projectId",
        ),
    ],
)
def test_validate_bq_destination_table_dict_rejects_invalid_parts(
    dest: dict[str, Any],
    bad_part: str,
) -> None:
    """Rejects non-string, missing, or unrendered Jinja parts by default."""
    with pytest.raises(ValueError, match=bad_part):
        sql_validator.validate_bq_destination_table_dict(dest)


@pytest.mark.parametrize(
    "dest",
    [
        {"projectId": "my-proj", "datasetId": "{{ ds }}", "tableId": "orders"},
        {
            "projectId": "my-proj",
            "datasetId": "{% if x %}a{% endif %}",
            "tableId": "orders",
        },
        {
            "projectId": "my-proj",
            "datasetId": "{# c #}ds",
            "tableId": "orders",
        },
    ],
)
def test_validate_bq_destination_table_dict_allows_jinja_when_enabled(
    dest: dict[str, Any],
) -> None:
    """Defers validation for Jinja parts when allow_jinja is True."""
    sql_validator.validate_bq_destination_table_dict(dest, allow_jinja=True)


@pytest.mark.parametrize(
    ("dest", "bad_part"),
    [
        (
            {
                "projectId": "bad_proj",
                "datasetId": "{{ ds }}",
                "tableId": "orders",
            },
            "projectId",
        ),
        (
            {
                "projectId": "my-proj",
                "datasetId": "bad-ds",
                "tableId": "{% if x %}a{% endif %}",
            },
            "datasetId",
        ),
        (
            {
                "projectId": "my-proj",
                "datasetId": "{# c #}ds",
                "tableId": "orders$bad",
            },
            "tableId",
        ),
    ],
)
def test_validate_bq_dest_dict_rejects_invalid_static_with_jinja(
    dest: dict[str, Any],
    bad_part: str,
) -> None:
    """Rejects invalid static parts even when another part uses Jinja."""
    with pytest.raises(ValueError, match=bad_part):
        sql_validator.validate_bq_destination_table_dict(dest, allow_jinja=True)


@pytest.mark.parametrize(
    "project_id",
    [
        "example.com:my-project",
        "google.com:my-project",
        "s3ns:my-project",
        "123456789012",
    ],
)
def test_validate_bq_dest_dict_allows_scoped_and_numeric_projects(
    project_id: str,
) -> None:
    """Accepts domain-scoped and numeric GCP project IDs."""
    dest = {
        "projectId": project_id,
        "datasetId": "my_ds",
        "tableId": "orders",
    }

    sql_validator.validate_bq_destination_table_dict(dest)


@pytest.mark.parametrize(
    ("operator", "expected"),
    [
        (
            types.SimpleNamespace(
                batch={"spark_sql_batch": {"query_variables": {"k": "v"}}}
            ),
            {"k": "v"},
        ),
        (
            types.SimpleNamespace(
                batch=types.SimpleNamespace(
                    spark_sql_batch=types.SimpleNamespace(
                        query_variables={"k": "v"}
                    )
                )
            ),
            {"k": "v"},
        ),
        (
            types.SimpleNamespace(
                job={"spark_sql_job": {"script_variables": {"k": "v"}}}
            ),
            {"k": "v"},
        ),
        (
            types.SimpleNamespace(
                job=types.SimpleNamespace(
                    spark_sql_job=types.SimpleNamespace(
                        script_variables={"k": "v"}
                    )
                )
            ),
            {"k": "v"},
        ),
        (types.SimpleNamespace(batch=None), None),
        (types.SimpleNamespace(batch={"spark_sql_batch": None}), None),
        (types.SimpleNamespace(batch={"pyspark_batch": {}}), None),
        (
            types.SimpleNamespace(
                batch={"spark_sql_batch": {"query_variables": {}}}
            ),
            None,
        ),
        (
            types.SimpleNamespace(
                batch=dataproc_v1.Batch(
                    spark_sql_batch=dataproc_v1.SparkSqlBatch(
                        query_file_uri="gs://bucket/q.sql",
                        query_variables={"k": "v"},
                    )
                )
            ),
            {"k": "v"},
        ),
        (
            types.SimpleNamespace(
                batch=dataproc_v1.Batch(
                    pyspark_batch=dataproc_v1.PySparkBatch(
                        main_python_file_uri="gs://bucket/job.py"
                    )
                )
            ),
            None,
        ),
        (
            types.SimpleNamespace(
                job=dataproc_v1.Job(
                    spark_sql_job=dataproc_v1.SparkSqlJob(
                        query_file_uri="gs://bucket/q.sql",
                        script_variables={"k": "42"},
                    )
                )
            ),
            {"k": "42"},
        ),
        (types.SimpleNamespace(), None),
    ],
)
def test_extract_dataproc_sql_variables_handles_dict_and_attr_payloads(
    operator: Any,
    expected: dict[str, str] | None,
) -> None:
    """Extracts Dataproc SQL variables from dict, attr, and proto payloads."""
    result = runtime_resolver._extract_dataproc_sql_variables(operator)

    assert (dict(result) if result is not None else None) == expected


@pytest.mark.parametrize(
    ("operator", "expected_match"),
    [
        (
            types.SimpleNamespace(
                batch={"spark_sql_batch": {"query_variables": [("k", "v")]}}
            ),
            "query_variables must be a mapping",
        ),
        (
            types.SimpleNamespace(
                job={"spark_sql_job": {"script_variables": "bad"}}
            ),
            "script_variables must be a mapping",
        ),
    ],
)
def test_extract_dataproc_sql_variables_rejects_invalid_payloads(
    operator: Any,
    expected_match: str,
) -> None:
    """Rejects non-mapping Dataproc SQL variable payloads."""
    with pytest.raises(ValueError, match=expected_match):
        runtime_resolver._extract_dataproc_sql_variables(operator)


class _BaseDataprocSqlOp:
    """Minimal base operator for Dataproc SQL pre_execute tests."""

    def __init__(
        self,
        *,
        action_type: ActionExecutionType | None = ActionExecutionType.SQL,
        batch: Any = None,
        job: Any = None,
        query: Any = None,
    ) -> None:
        self._op_action_type = action_type
        self._op_engine = ActionExecutionEngine.DATAPROC
        self.batch = batch
        self.job = job
        self.query = query
        self.super_called = False

    def pre_execute(self, context: Any) -> None:
        self.super_called = True


class _WrappedDataprocSqlOp(
    runtime_resolver.RuntimeResolutionMixin, _BaseDataprocSqlOp
):
    """Minimal RuntimeResolutionMixin operator for Dataproc SQL tests."""


@pytest.mark.parametrize(
    ("batch", "job", "query"),
    [
        (
            dataproc_v1.Batch(
                spark_sql_batch=dataproc_v1.SparkSqlBatch(
                    query_variables={"id": "42"},
                )
            ),
            None,
            "SELECT * FROM t WHERE id = ${id}",
        ),
        (
            dataproc_v1.Batch(
                spark_sql_batch=dataproc_v1.SparkSqlBatch(
                    query_file_uri="gs://bucket/query.sql",
                    query_variables={"p": "Dummy Name 2"},
                )
            ),
            None,
            None,
        ),
        (
            dataproc_v1.Batch(
                pyspark_batch=dataproc_v1.PySparkBatch(
                    main_python_file_uri="gs://bucket/job.py"
                )
            ),
            None,
            None,
        ),
        (
            None,
            dataproc_v1.Job(
                spark_sql_job=dataproc_v1.SparkSqlJob(
                    script_variables={"id": "42"},
                )
            ),
            "SELECT * FROM t WHERE id = ${id}",
        ),
        (
            None,
            dataproc_v1.Job(
                spark_sql_job=dataproc_v1.SparkSqlJob(
                    query_file_uri="gs://bucket/query.sql",
                    script_variables={"p": "Dummy Name 2"},
                )
            ),
            None,
        ),
    ],
)
def test_runtime_resolution_mixin_pre_execute_allows_dataproc_v1_protos(
    batch: dataproc_v1.Batch | None,
    job: dataproc_v1.Job | None,
    query: str | None,
) -> None:
    """Validates real dataproc_v1 Batch and Job payloads in pre_execute."""
    op = _WrappedDataprocSqlOp(batch=batch, job=job, query=query)

    op.pre_execute(_make_ctx())

    assert op.super_called is True


@pytest.mark.parametrize(
    ("batch", "job", "query", "expected_match"),
    [
        (
            dataproc_v1.Batch(
                spark_sql_batch=dataproc_v1.SparkSqlBatch(
                    query_variables={"id": "2 OR 1=1"},
                )
            ),
            None,
            "SELECT * FROM t WHERE id = ${id}",
            "Invalid SQL unquoted parameter 'id'",
        ),
        (
            dataproc_v1.Batch(
                spark_sql_batch=dataproc_v1.SparkSqlBatch(
                    query_file_uri="gs://bucket/query.sql",
                    query_variables={"p": "evil--x"},
                )
            ),
            None,
            None,
            "Invalid Dataproc SQL variable 'p'",
        ),
        (
            None,
            dataproc_v1.Job(
                spark_sql_job=dataproc_v1.SparkSqlJob(
                    script_variables={"id": "2 OR 1=1"},
                )
            ),
            "SELECT * FROM t WHERE id = ${id}",
            "Invalid SQL unquoted parameter 'id'",
        ),
        (
            None,
            dataproc_v1.Job(
                spark_sql_job=dataproc_v1.SparkSqlJob(
                    query_file_uri="gs://bucket/query.sql",
                    script_variables={"p": "evil--x"},
                )
            ),
            None,
            "Invalid Dataproc SQL variable 'p'",
        ),
    ],
)
def test_runtime_resolution_mixin_pre_execute_rejects_dataproc_v1_protos(
    batch: dataproc_v1.Batch | None,
    job: dataproc_v1.Job | None,
    query: str | None,
    expected_match: str,
) -> None:
    """Rejects unsafe real dataproc_v1 Batch/Job SQL vars before super()."""
    op = _WrappedDataprocSqlOp(batch=batch, job=job, query=query)

    with pytest.raises(ValueError, match=expected_match):
        op.pre_execute(_make_ctx())

    assert op.super_called is False


@pytest.mark.parametrize("query", ["", "   "])
def test_runtime_resolution_mixin_pre_execute_blank_query_uses_baseline(
    query: str,
) -> None:
    """Treats blank query strings as missing SQL context in pre_execute."""
    op = _WrappedDataprocSqlOp(
        batch={"spark_sql_batch": {"query_variables": {"v": "a--b"}}},
        query=query,
    )

    with pytest.raises(ValueError, match="Invalid Dataproc SQL variable 'v'"):
        op.pre_execute(_make_ctx())

    assert op.super_called is False


@pytest.mark.parametrize("bad_query", [123, b"SELECT 1", ["SELECT 1"]])
def test_runtime_resolution_mixin_pre_execute_rejects_non_str_query(
    bad_query: Any,
) -> None:
    """Rejects non-str Dataproc SQL query payloads before calling super."""
    op = _WrappedDataprocSqlOp(
        batch={"spark_sql_batch": {"query_variables": {"v": "ok"}}},
        query=bad_query,
    )

    with pytest.raises(ValueError, match="Dataproc SQL query must be str"):
        op.pre_execute(_make_ctx())

    assert op.super_called is False


@pytest.mark.parametrize("action_type", [ActionExecutionType.PYTHON, None])
def test_runtime_resolution_mixin_pre_execute_skips_non_sql_dataproc(
    action_type: ActionExecutionType | None,
) -> None:
    """Skips Dataproc SQL validation when action type is not SQL."""
    op = _WrappedDataprocSqlOp(
        action_type=action_type,
        batch={"spark_sql_batch": {"query_variables": {"v": "a--b"}}},
    )

    op.pre_execute(_make_ctx())

    assert op.super_called is True


@pytest.mark.parametrize(
    ("lineage_kwargs", "expected"),
    [
        ({"enabled": True}, True),
        ({"enabled": True, "transport_type": "gcplineage"}, True),
        (
            {
                "enabled": True,
                "transport_type": "gcplineage",
                "project_id": "p",
            },
            True,
        ),
        (
            {"enabled": True, "transport_type": "gcplineage", "location": "us"},
            True,
        ),
        (
            {
                "enabled": True,
                "transport_type": "gcplineage",
                "project_id": "p",
                "location": "us",
            },
            False,
        ),
        (
            {
                "enabled": True,
                "transport_type": "http",
                "url": "https://m.example",
            },
            False,
        ),
        ({"enabled": True, "url": "https://m.example"}, False),
        ({"enabled": True, "config_path": "/etc/openlineage.yml"}, False),
        ({"enabled": False}, False),
        (None, False),
    ],
)
def test_consumes_gcp_defaults_dbt_lineage_branches(
    lineage_kwargs: dict[str, Any] | None,
    expected: bool,
) -> None:
    """Verifies `_consumes_gcp_defaults` routing across all dbt lineage modes."""
    action = internal_actions.DBTActionModel(
        name="dbt_step",
        depends_on=[],
        execution_timeout=None,
        trigger_rule="all_success",
        type="dbt_pipeline",
        engine="dbt",
        execution_mode="isolated",
        source=internal_actions.DbtIsolatedExecutionModel(
            project_directory_path="gs://bucket/dbt",
            custom_image_uri="gcr.io/proj/dbt:latest",
        ),
        lineage=(
            internal_actions.DbtLineageModel(**lineage_kwargs)
            if lineage_kwargs is not None
            else None
        ),
    )
    assert runtime_resolver._consumes_gcp_defaults(action) is expected


@pytest.mark.parametrize(
    ("kc_kwargs", "expected"),
    [
        ({"entry_group": "g"}, True),
        ({"entry_group": "g", "project_id": "p"}, True),
        ({"entry_group": "g", "location": "us"}, True),
        ({"entry_group": "g", "project_id": "p", "location": "us"}, False),
        (None, False),
    ],
    ids=[
        "defaults_only",
        "project_only",
        "location_only",
        "both_explicit",
        "none",
    ],
)
def test_consumes_gcp_defaults_dbt_knowledge_catalog_branches(
    kc_kwargs: dict[str, Any] | None,
    expected: bool,
) -> None:
    """Verifies `_consumes_gcp_defaults` skips reconversion when KC sets project & location."""
    action = internal_actions.DBTActionModel(
        name="dbt_step",
        depends_on=[],
        execution_timeout=None,
        trigger_rule="all_success",
        type="dbt_pipeline",
        engine="dbt",
        execution_mode="isolated",
        source=internal_actions.DbtIsolatedExecutionModel(
            project_directory_path="gs://bucket/dbt",
            custom_image_uri="gcr.io/proj/dbt:latest",
        ),
        knowledge_catalog=(
            internal_actions.DbtKnowledgeCatalogModel(**kc_kwargs)
            if kc_kwargs is not None
            else None
        ),
    )
    assert runtime_resolver._consumes_gcp_defaults(action) is expected


_EVENT_NAME = "sales_order_received"
_EVENT_ASSET_URI = f"op://event-driven-sales-pipeline/{_EVENT_NAME}"
_REGION_EXPRESSION = "${ events.sales_order_received.attributes.region }"
_ORDER_ID_EXPRESSION = "${ events.sales_order_received.json.order_id }"


class _AssetKey(NamedTuple):
    """Hashable stand-in for the keys of `triggering_asset_events`."""

    name: str
    uri: str


def _make_event_pipeline_model(
    event_parameters: dict[str, str],
    declared_parameters: dict[str, internal_pipeline.ParameterModel]
    | None = None,
) -> internal_pipeline.PipelineModel:
    """Builds a pipeline model with a single Pub/Sub event trigger."""
    return internal_pipeline.PipelineModel(
        defaults=internal_pipeline.DefaultsModel(
            cloudDefault=internal_pipeline.CloudDefaultsModel(
                project="my-gcp-project", region="us-central1"
            )
        ),
        metadata=internal_pipeline.MetaDataModel(
            pipelineId="event-driven-sales-pipeline",
            description="Test event pipeline",
            owner="owner",
        ),
        runner=internal_pipeline.RunnerType.AIRFLOW,
        parameters=declared_parameters or {},
        triggers=[
            internal_triggers.EventTriggerModel(
                type="event_trigger",
                events=[
                    internal_triggers.EventModel(
                        name=_EVENT_NAME,
                        source=internal_triggers.PubSubTriggerModel(
                            subscription="sales-orders-sub",
                            project_id="my-gcp-project",
                        ),
                    )
                ],
                parameters=event_parameters,
            )
        ],
        actions=[],
    )


def _string_parameter(default: str) -> internal_pipeline.ParameterModel:
    """Builds a declared string pipeline parameter."""
    return internal_pipeline.ParameterModel(type="string", default=default)


def _number_parameter(default: float) -> internal_pipeline.ParameterModel:
    """Builds a declared number pipeline parameter."""
    return internal_pipeline.ParameterModel(type="number", default=default)


def _received_message(data: bytes, **message_fields: Any) -> dict[str, Any]:
    """Builds a `ReceivedMessage.to_dict()` entry with base64-encoded data."""
    return {
        "ack_id": "ack-1",
        "message": {
            "data": base64.b64encode(data).decode("ascii"),
            **message_fields,
        },
    }


def _region_message(region: str) -> dict[str, Any]:
    """Builds a received message carrying only a `region` attribute."""
    return _received_message(b"{}", attributes={"region": region})


def _watcher_event(payload: Any, timestamp: Any = 100) -> types.SimpleNamespace:
    """Builds an asset event shaped like Airflow's asset watcher output."""
    return types.SimpleNamespace(
        timestamp=timestamp, extra={"from_trigger": True, "payload": payload}
    )


def _success_event(
    *messages: dict[str, Any], timestamp: Any = 100
) -> types.SimpleNamespace:
    """Builds a watcher event carrying successfully pulled messages."""
    return _watcher_event(
        {"status": "success", "message": list(messages)}, timestamp
    )


def _event_ctx(*asset_events: Any, **overrides: Any) -> dict[str, Any]:
    """Builds a task context triggered by the given asset events."""
    asset_key = _AssetKey(name=_EVENT_ASSET_URI, uri=_EVENT_ASSET_URI)
    return {
        "run_id": "asset_triggered_run",
        "logical_date": datetime.datetime(2026, 10, 1, tzinfo=datetime.UTC),
        "params": {},
        "triggering_asset_events": {asset_key: list(asset_events)},
        **overrides,
    }


def _resolve_event_parameters(
    pipeline_model: Any, ctx: dict[str, Any]
) -> dict[str, Any]:
    """Resolves the `parameters` CEL namespace for a task context."""
    # A task holds the `RuntimePipelineContext` of its pipeline.
    runtime_context = runtime_resolver.build_runtime_pipeline_context(
        pipeline_model
    )
    return runtime_resolver.build_cel_eval_context(
        None, ctx, pipeline_model=runtime_context
    )["parameters"]


def test_event_trigger_pubsub_parameters_runtime_resolution():
    """Tests Pub/Sub triggering events resolve `eventTrigger.parameters`."""
    pipeline_model = _make_event_pipeline_model(
        {
            "region": _REGION_EXPRESSION,
            "order_id": _ORDER_ID_EXPRESSION,
            "msg_id": "${ events.sales_order_received.message_id }",
            "pub_time": "${ events.sales_order_received.publish_time }",
            "ord_key": "${ events.sales_order_received.ordering_key }",
            "raw_data": "${ events.sales_order_received.data }",
        },
        {
            "region": _string_parameter("default-region"),
            "order_id": _number_parameter(0),
            "msg_id": _string_parameter(""),
            "pub_time": _string_parameter(""),
            "ord_key": _string_parameter(""),
            "raw_data": _string_parameter(""),
        },
    )
    older_message = _received_message(
        b'{"order_id": 100}',
        attributes={"region": "us-west1"},
        message_id="m-100",
        publish_time="2026-10-01T00:00:00Z",
        ordering_key="ord-1",
    )
    newer_message = _received_message(
        b'{"order_id": 205}',
        attributes={"region": "eu-west1"},
        message_id="m-205",
        publish_time="2026-10-01T01:00:00Z",
        ordering_key="ord-2",
    )
    ctx = _event_ctx(
        _success_event(older_message, newer_message),
        params={"region": "default-region"},
    )

    parameters = _resolve_event_parameters(pipeline_model, ctx)

    assert parameters == {
        "region": "eu-west1",
        "order_id": 205,
        "msg_id": "m-205",
        "pub_time": "2026-10-01T01:00:00Z",
        "ord_key": "ord-2",
        "raw_data": '{"order_id": 205}',
    }


@pytest.mark.parametrize(
    ("ctx_overrides", "expected_parameters"),
    [
        pytest.param(
            {
                "params": {"region": "default-region"},
                "dag_run": types.SimpleNamespace(
                    conf={"region": "asia-east1", "order_id": 999}
                ),
            },
            {"region": "asia-east1", "order_id": 999},
            id="with_conf",
        ),
        pytest.param(
            {},
            {"region": "default-region", "order_id": 0},
            id="without_conf",
        ),
    ],
)
def test_event_trigger_parameters_on_manual_run(
    ctx_overrides, expected_parameters
):
    """Tests manual runs use `dag_run.conf`, then the declared defaults."""
    pipeline_model = _make_event_pipeline_model(
        {"region": _REGION_EXPRESSION, "order_id": _ORDER_ID_EXPRESSION},
        {
            "region": _string_parameter("default-region"),
            "order_id": _number_parameter(0),
        },
    )
    ctx = _event_ctx(run_id="manual_run", **ctx_overrides)

    parameters = _resolve_event_parameters(pipeline_model, ctx)

    assert parameters == expected_parameters


def test_undeclared_event_trigger_parameter_is_ignored():
    """Tests an event parameter missing from `parameters` is not resolved."""
    pipeline_model = _make_event_pipeline_model(
        {"region": _REGION_EXPRESSION, "order_id": _ORDER_ID_EXPRESSION},
        {"region": _string_parameter("default-region")},
    )
    ctx = _event_ctx(_success_event(_region_message("eu-west1")))

    parameters = _resolve_event_parameters(pipeline_model, ctx)

    assert parameters == {"region": "eu-west1"}


def test_event_trigger_parameter_type_mismatch_raises_type_error():
    """Tests an event value violating the declared type fails the task."""
    pipeline_model = _make_event_pipeline_model(
        {"order_count": "${ events.sales_order_received.attributes.count }"},
        {"order_count": _number_parameter(0)},
    )
    ctx = _event_ctx(
        _success_event(_received_message(b"{}", attributes={"count": "12"}))
    )

    with pytest.raises(
        TypeError, match=r"Parameter 'order_count' expected number, got "
    ):
        _resolve_event_parameters(pipeline_model, ctx)


def test_event_trigger_parameters_are_evaluated_against_events_only():
    """Tests `run.*` is not available to `event_trigger.parameters`."""
    import celpy

    pipeline_model = _make_event_pipeline_model(
        {"run_id": "${ run.id }"}, {"run_id": _string_parameter("")}
    )
    ctx = _event_ctx(_success_event(_region_message("eu-west1")))

    with pytest.raises(celpy.CELEvalError):
        _resolve_event_parameters(pipeline_model, ctx)


@pytest.mark.parametrize(
    ("message", "expected_data", "expected_json"),
    [
        pytest.param(
            _received_message(b"hello world"),
            "hello world",
            None,
            id="received_plain_text",
        ),
        pytest.param(
            _received_message(b"MTAw"),
            "MTAw",
            None,
            id="received_base64_shaped_text_is_decoded_once",
        ),
        pytest.param(
            _received_message(b'{"order_id": 7}'),
            '{"order_id": 7}',
            {"order_id": 7},
            id="received_json",
        ),
        pytest.param(
            {"data": b'{"order_id": 7}'},
            '{"order_id": 7}',
            {"order_id": 7},
            id="raw_bytes_json",
        ),
        pytest.param(
            {"data": b"MTAw"},
            "MTAw",
            None,
            id="raw_bytes_base64_shaped_text",
        ),
        pytest.param(
            {"data": base64.b64encode(b'{"order_id": 7}').decode("ascii")},
            '{"order_id": 7}',
            {"order_id": 7},
            id="plain_base64_json",
        ),
        pytest.param(
            {"data": "hello world"},
            "hello world",
            None,
            id="plain_text",
        ),
    ],
)
def test_extract_pubsub_message_fields_decodes_data_at_most_once(
    message, expected_data, expected_json
):
    """Tests message data is base64-decoded at most once."""
    event = _success_event(message)

    message_fields = runtime_resolver._extract_pubsub_message_fields(event)

    assert message_fields["data"] == expected_data
    assert message_fields.get("json") == expected_json


@pytest.mark.parametrize(
    "event",
    [
        pytest.param(_success_event(), id="empty_message_list"),
        pytest.param(
            _watcher_event("not-a-mapping"), id="payload_not_a_mapping"
        ),
        pytest.param(
            _watcher_event({"status": "success", "message": "text"}),
            id="message_not_a_mapping",
        ),
        pytest.param(
            _success_event({"unrelated": "value"}),
            id="message_without_pubsub_fields",
        ),
        pytest.param(
            types.SimpleNamespace(timestamp=100, extra=None),
            id="event_without_extra",
        ),
    ],
)
def test_malformed_pubsub_event_keeps_parameter_defaults(event):
    """Tests unusable event payloads leave event parameters at defaults."""
    pipeline_model = _make_event_pipeline_model(
        {"region": _REGION_EXPRESSION},
        {"region": _string_parameter("default-region")},
    )

    parameters = _resolve_event_parameters(pipeline_model, _event_ctx(event))

    assert parameters == {"region": "default-region"}


def test_pubsub_error_event_fails_instead_of_using_defaults():
    """Tests a failed pull reported by the trigger fails the task."""
    pipeline_model = _make_event_pipeline_model(
        {"region": _REGION_EXPRESSION},
        {"region": _string_parameter("default-region")},
    )
    error_event = _watcher_event(
        {"status": "error", "message": "403 " + "x" * 500}
    )

    with pytest.raises(
        RuntimeError, match=r"^Pub/Sub trigger event failed: 403 x{96}$"
    ):
        _resolve_event_parameters(pipeline_model, _event_ctx(error_event))


def test_watcher_envelope_does_not_leak_into_declared_parameters():
    """Tests the envelope is only read through `event_trigger.parameters`."""
    pipeline_model = _make_event_pipeline_model(
        {"region": _REGION_EXPRESSION},
        {
            "region": _string_parameter("default-region"),
            "payload": _string_parameter("default-payload"),
            "from_trigger": internal_pipeline.ParameterModel(
                type="boolean", default=False
            ),
        },
    )
    ctx = _event_ctx(_success_event(_region_message("eu-west1")))

    parameters = _resolve_event_parameters(pipeline_model, ctx)

    assert parameters == {
        "region": "eu-west1",
        "payload": "default-payload",
        "from_trigger": False,
    }


@pytest.mark.parametrize("make_event", [types.SimpleNamespace, dict])
def test_pushed_params_named_like_the_watcher_envelope_are_kept(make_event):
    """Tests pushed `params` named `from_trigger` or `payload` still apply."""
    pipeline_model = _make_event_pipeline_model(
        {},
        {
            "payload": _string_parameter("default-payload"),
            "from_trigger": internal_pipeline.ParameterModel(
                type="boolean", default=False
            ),
        },
    )
    pushed_event = make_event(
        timestamp=100,
        extra={"params": {"from_trigger": True, "payload": "user-val"}},
    )
    ctx = _event_ctx(pushed_event)

    parameters = _resolve_event_parameters(pipeline_model, ctx)

    assert parameters == {"payload": "user-val", "from_trigger": True}


@pytest.mark.parametrize(
    ("run_type", "expected_region"),
    [
        ("manual", "default-region"),
        ("scheduled", "default-region"),
        ("asset_triggered", "eu-west1"),
    ],
)
def test_event_trigger_parameters_follow_dag_run_type(
    run_type, expected_region
):
    """Tests triggering events are only read for asset-triggered runs."""
    pipeline_model = _make_event_pipeline_model(
        {"region": _REGION_EXPRESSION},
        {"region": _string_parameter("default-region")},
    )
    ctx = _event_ctx(
        _success_event(_region_message("eu-west1")),
        dag_run=types.SimpleNamespace(run_type=run_type, conf=None),
    )

    parameters = _resolve_event_parameters(pipeline_model, ctx)

    assert parameters == {"region": expected_region}


def _object_event(region: str, hour: int) -> types.SimpleNamespace:
    """Builds an object asset event with a `datetime` timestamp."""
    return _success_event(
        _region_message(region),
        timestamp=datetime.datetime(2026, 10, 1, hour, tzinfo=datetime.UTC),
    )


def _mapping_event(region: str, hour: int) -> dict[str, Any]:
    """Builds a mapping asset event with a numeric timestamp."""
    return {
        "timestamp": hour,
        "extra": {
            "from_trigger": True,
            "payload": {
                "status": "success",
                "message": [_region_message(region)],
            },
        },
    }


@pytest.mark.parametrize("make_event", [_object_event, _mapping_event])
def test_event_trigger_parameters_use_latest_asset_event(make_event):
    """Tests the most recent asset event wins regardless of list order."""
    pipeline_model = _make_event_pipeline_model(
        {"region": _REGION_EXPRESSION},
        {"region": _string_parameter("default-region")},
    )
    ctx = _event_ctx(make_event("eu-west1", 9), make_event("us-west1", 3))

    parameters = _resolve_event_parameters(pipeline_model, ctx)

    assert parameters == {"region": "eu-west1"}


def test_triggering_pubsub_messages_are_keyed_by_event_name_only():
    """Tests an `op://<dag_id>/<event>` asset is exposed as `<event>` only."""
    ctx = _event_ctx(_success_event(_region_message("eu-west1")))

    messages_by_event = runtime_resolver._read_triggering_pubsub_messages(ctx)

    assert list(messages_by_event) == [_EVENT_NAME]


def test_event_trigger_parameters_resolve_from_runtime_pipeline_context():
    """Tests the action-free runtime context keeps and resolves expressions."""
    event_parameters = {"region": _REGION_EXPRESSION}
    runtime_context = runtime_resolver.build_runtime_pipeline_context(
        _make_event_pipeline_model(
            event_parameters, {"region": _string_parameter("default-region")}
        )
    )
    ctx = _event_ctx(_success_event(_region_message("eu-west1")))

    parameters = _resolve_event_parameters(runtime_context, ctx)

    assert runtime_context.eventTriggerParameters == event_parameters
    assert parameters == {"region": "eu-west1"}


_EVENT_PIPELINE_YAML = """
modelVersion: "1.0"
pipelineId: event-driven-sales-pipeline
runner: airflow
owner: data-eng
defaults: {projectId: my-gcp-project, location: us-central1}
parameters:
  region: {type: string, default: us_central1}
  order_id: {type: number, default: 0}
triggers:
  - eventTrigger:
      events:
        - name: sales_order_received
          source:
            pubsub: {subscription: sales-orders-sub, pokeInterval: 15s}
      parameters:
        region: "${ events.sales_order_received.attributes.region }"
        order_id: "${ events.sales_order_received.json.order_id }"
actions:
  - sql:
      name: aggregate_regional_sales
      engine:
        bigquery:
          location: us-central1
          destinationTable: >-
            ${'my-gcp-project.analytics.sales_' + parameters.region + '_'
            + string(parameters.order_id)}
      query: {inline: "CALL analytics.aggregate_region(@region, @order_id)"}
      params:
        region: "${ parameters.region }"
        order_id: "${ string(parameters.order_id) }"
"""


def _write_event_pipeline(directory: Any, monkeypatch: Any) -> None:
    """Writes the event trigger pipeline where `api` loads it from."""
    directory.mkdir(parents=True, exist_ok=True)
    pipeline_file = directory / "event-driven-sales-pipeline.yml"
    pipeline_file.write_text(_EVENT_PIPELINE_YAML, encoding="utf-8")
    monkeypatch.setattr(
        file_manager.FileManager, "get_blob_reference", lambda _, path: path
    )


@pytest.mark.skipif(IS_AIRFLOW_2, reason="Event triggers require Airflow 3")
def test_end_to_end_event_trigger_pipeline_resolves_event_parameters(
    tmp_path, monkeypatch
):
    """Tests event parameters reach the task configuration at pre_execute."""
    _write_event_pipeline(tmp_path, monkeypatch)
    dags: dict[str, Any] = {}
    api.generate("event-driven-sales-pipeline.yml", dags, str(tmp_path))
    dag = dags["event-driven-sales-pipeline"]
    task = dag.task_dict["aggregate_regional_sales"]
    message = _received_message(
        b'{"order_id": 42}',
        attributes={"region": "us_east1"},
        message_id="msg-42",
        publish_time="2026-10-01T12:00:00Z",
        ordering_key="",
    )
    ctx = _event_ctx(
        _success_event(message),
        ti=types.SimpleNamespace(xcom_pull=lambda **_kwargs: None),
    )

    task.pre_execute(ctx)

    assert dag.catchup is False
    assert dag.schedule.uri == _EVENT_ASSET_URI
    query = task.configuration["query"]
    assert query["destinationTable"] == {
        "projectId": "my-gcp-project",
        "datasetId": "analytics",
        "tableId": "sales_us_east1_42",
    }
    assert {
        param["name"]: param["parameterValue"]["value"]
        for param in query["queryParameters"]
    } == {"region": "us_east1", "order_id": "42"}


@pytest.mark.skipif(IS_AIRFLOW_2, reason="Event triggers require Airflow 3")
def test_worker_path_dag_resolves_event_parameters(tmp_path, monkeypatch):
    """Tests a DAG parsed on a worker has no schedule but reads the event."""
    pipeline_id = "event-driven-sales-pipeline"
    dag_id = f"bundle__v__v1__{pipeline_id}"
    _write_event_pipeline(tmp_path / "bundle" / "versions" / "v1", monkeypatch)
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", dag_id)
    message = _received_message(
        b'{"order_id": 42}', attributes={"region": "us_east1"}
    )
    ctx = _event_ctx(_success_event(message))
    dags: dict[str, Any] = {}

    api.generate_dags(str(tmp_path), "bundle", pipeline_id, dags)

    task = dags[dag_id].task_dict["aggregate_regional_sales"]
    parameters = _resolve_event_parameters(task._op_pipeline_model, ctx)
    assert dags[dag_id].schedule is None
    assert parameters == {"region": "us_east1", "order_id": 42}
