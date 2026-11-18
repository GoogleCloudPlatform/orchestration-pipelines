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
"""Runner and runtime version compatibility validator for pipeline models."""

from __future__ import annotations

import dataclasses
import re
from collections.abc import Iterable, Iterator
from typing import Any

from google.protobuf.descriptor import (
    EnumDescriptor,
    EnumValueDescriptor,
    FieldDescriptor,
)
from google.protobuf.message import Message
from packaging.version import InvalidVersion, Version

from orchestration_pipelines_models.pipeline_v1_model.pipeline_validation import (
    PipelineValidator,
)
from orchestration_pipelines_models.pipeline_v1_model.protos import (
    validation_pb2,
)

__all__ = [
    "CompatibilityIssue",
    "RunnerCompatibilityValidator",
    "SKIPPED_MESSAGE_TYPES",
    "SupportRule",
    "SupportRules",
]

SKIPPED_MESSAGE_TYPES = frozenset(
    {"google.protobuf.Struct", "google.protobuf.Value"}
)

_RUNNER_NAME_RE = re.compile(r"\A[a-zA-Z0-9_-]+\Z")
_COMPOSER_BUILD_RE = re.compile(r"-build\.[0-9]+\Z", re.ASCII | re.IGNORECASE)
_VERSION_FORMAT_ERROR = (
    "Invalid version string '{version}'. Expected PEP 440 or numeric "
    "version in 'major[.minor[.patch]]' format (e.g., '2.9', "
    "'2.10.5', '2.10.5+composer', '2.10.5-build.1')."
)


def _validate_runner(runner: str) -> str:
    """Validates that the target runner is a clean identifier string."""
    # Accepts any valid identifier (not just known proto enum members) so
    # unknown runners produce CompatibilityIssues rather than ValueErrors;
    # isinstance guards against passing protobuf enum ints at runtime.
    if not isinstance(runner, str) or not _RUNNER_NAME_RE.fullmatch(runner):
        raise ValueError(
            "Target runner must be a non-empty string containing only "
            "ASCII letters, digits, underscores, or hyphens."
        )
    return runner


def _parse_version(version: str) -> Version:
    """Parses a PEP 440 version string, ignoring Composer build/local labels."""
    if (
        not isinstance(version, str)
        or not version
        or not version.isascii()
        or not version[0].isdigit()
        or any(ch.isspace() for ch in version)
    ):
        raise ValueError(_VERSION_FORMAT_ERROR.format(version=version))

    base, sep, local = version.partition("+")
    normalized = f"{_COMPOSER_BUILD_RE.sub('', base)}{sep}{local}"
    try:
        parsed = Version(normalized)
    except InvalidVersion as err:
        raise ValueError(_VERSION_FORMAT_ERROR.format(version=version)) from err

    if parsed.epoch != 0 or len(parsed.release) > 3:
        raise ValueError(_VERSION_FORMAT_ERROR.format(version=version))

    return Version(parsed.public) if parsed.local is not None else parsed


def _is_traversable_field(field: FieldDescriptor) -> bool:
    """Returns True if field values require message or enum inspection."""
    return field.type in (
        FieldDescriptor.TYPE_MESSAGE,
        FieldDescriptor.TYPE_ENUM,
    )


def _get_map_value_field(field: FieldDescriptor) -> FieldDescriptor | None:
    """Returns the value descriptor for a protobuf map field, or None."""
    if not PipelineValidator.is_map_field(field) or field.message_type is None:
        return None

    return field.message_type.fields_by_name.get("value")


def _is_list_field(field: FieldDescriptor) -> bool:
    """Returns True if field is a repeated list (excluding protobuf maps)."""
    return PipelineValidator.is_field_repeated(
        field
    ) and not PipelineValidator.is_map_field(field)


def _join_field_path(prefix: str, field_name: str) -> str:
    """Appends a child field segment (e.g., 'parent.child')."""
    return f"{prefix}.{field_name}" if prefix else field_name


def _with_map_key(path: str, key: Any) -> str:
    """Appends a map key selector (e.g., "map_field['key']")."""
    return f"{path}[{key!r}]"


def _with_list_index(path: str, index: int) -> str:
    """Appends a list index selector (e.g., 'items[0]')."""
    return f"{path}[{index}]"


@dataclasses.dataclass(frozen=True, slots=True)
class CompatibilityIssue:
    """Represents a field or enum value incompatible with a target runtime.

    Attributes:
        field_path: Dot-separated instance path of the incompatible field.
        runner: Target runner identifier checked.
        runtime_version: Target runtime version checked, or None when only
            static runner support was validated.
        required_min_version: Minimum required version for the target runner,
            or None if the target runner is not supported in any version.
        supported_runners: Unique runner identifiers declared as supporting
            this field or enum value within its ancestor context.
        enum_value: Name of the incompatible enum value when the restriction
            comes from enum_value_supported_on, otherwise None.
    """

    field_path: str
    runner: str
    runtime_version: str | None = None
    required_min_version: str | None = None
    supported_runners: tuple[str, ...] = ()
    enum_value: str | None = None

    def __str__(self) -> str:
        """Formats a human-readable description of the compatibility issue."""
        subject = (
            f"Enum value '{self.enum_value}' on field '{self.field_path}'"
            if self.enum_value is not None
            else f"Field '{self.field_path}'"
        )

        if self.required_min_version is not None:
            return (
                f"{subject} requires runner '{self.runner}' version >= "
                f"{self.required_min_version} "
                f"(target: {self.runtime_version})."
            )

        runners_str = ", ".join(self.supported_runners) or "none"

        return (
            f"{subject} is not supported on runner '{self.runner}' "
            f"(supported on: {runners_str})."
        )


@dataclasses.dataclass(frozen=True, slots=True)
class SupportRule:
    """Declares support for a runner and optional minimum runtime version."""

    runner_name: str
    min_version: str | None = None
    _parsed_min_version: Version | None = dataclasses.field(
        default=None, init=False, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        if self.min_version is not None:
            object.__setattr__(
                self,
                "_parsed_min_version",
                _parse_version(self.min_version),
            )


@dataclasses.dataclass(frozen=True, slots=True)
class SupportRules:
    """Immutable collection of runner compatibility rules on a proto element."""

    # Variable-length tuple keeps the dataclass deeply immutable and hashable
    # while preserving proto declaration order.
    _entries: tuple[SupportRule, ...] = ()

    def __iter__(self) -> Iterator[SupportRule]:
        """Iterates over declared SupportRule entries in declaration order."""
        return iter(self._entries)

    def __len__(self) -> int:
        """Returns the number of declared SupportRule entries."""
        return len(self._entries)

    def __bool__(self) -> bool:
        """Returns True when at least one SupportRule is present."""
        return bool(self._entries)

    @classmethod
    def _from_proto(
        cls, entries: Iterable[validation_pb2.RunnerSupport]
    ) -> SupportRules | None:
        """Converts populated RunnerSupport proto entries into SupportRules."""
        rules = tuple(
            SupportRule(
                runner_name=entry.runner,
                min_version=entry.min_version or None,
            )
            for entry in entries
        )

        return cls(rules) if rules else None

    @classmethod
    def from_field(cls, field: FieldDescriptor) -> SupportRules | None:
        """Returns declared supported_on rules for a field, or None if unset."""
        if not field.has_options:
            return None

        options = field.GetOptions()
        if validation_pb2.supported_on not in options.Extensions:
            return None

        return cls._from_proto(options.Extensions[validation_pb2.supported_on])

    @classmethod
    def from_enum_value(
        cls, enum_val: EnumValueDescriptor
    ) -> SupportRules | None:
        """Returns declared supported_on rules for an enum value, or None."""
        if not enum_val.has_options:
            return None

        options = enum_val.GetOptions()
        if validation_pb2.enum_value_supported_on not in options.Extensions:
            return None

        return cls._from_proto(
            options.Extensions[validation_pb2.enum_value_supported_on]
        )

    def resolve_effective_runners(
        self, inherited_runners: tuple[str, ...] | None
    ) -> tuple[str, ...]:
        """Resolves allowed runners narrowed by optional ancestor constraints."""
        runners_dict = dict.fromkeys(rule.runner_name for rule in self._entries)
        declared_runners = tuple(runners_dict)

        if inherited_runners is None:
            return declared_runners

        return tuple(
            runner for runner in declared_runners if runner in inherited_runners
        )

    def supports_runner(self, runner: str) -> bool:
        """Returns True if at least one rule declares support for runner."""
        return any(rule.runner_name == runner for rule in self._entries)

    def _required_min_version_entry(
        self, runner: str
    ) -> tuple[str, Version] | None:
        """Returns the lowest required (raw, parsed) version pair for runner."""
        bounded: list[tuple[Version, str]] = []
        for rule in self._entries:
            if rule.runner_name != runner:
                continue

            if rule._parsed_min_version is None or rule.min_version is None:
                return None

            bounded.append((rule._parsed_min_version, rule.min_version))

        if not bounded:
            return None

        parsed, raw = min(bounded, key=lambda item: item[0])
        return raw, parsed

    def required_min_version(self, runner: str) -> str | None:
        """Returns the lowest required version for runner, or None if unbounded.

        Entries within a single supported_on annotation combine with OR
        semantics (satisfying any matching entry is sufficient), so an
        unbounded entry relaxes the version check and multiple bounded entries
        resolve to the lowest min_version.
        """
        entry = self._required_min_version_entry(runner)
        return entry[0] if entry is not None else None


@dataclasses.dataclass(frozen=True, slots=True)
class _FieldCheckResult:
    """Outcome of checking compatibility for a field or enum value.

    Attributes:
        stop_traversal: True if an incompatibility was recorded and subtree
            traversal must stop; False if the element is compatible and child
            fields may be inspected.
        effective_runners: Allowed runners narrowed by ancestor and current
            rules to pass down to child fields, or None if no ancestor on the
            path has declared supported_on restrictions yet.
    """

    stop_traversal: bool
    effective_runners: tuple[str, ...] | None = None


class _CompatibilityWalker:
    """Stateful single-pass walker that collects runner compatibility issues."""

    def __init__(
        self,
        runner: str,
        runtime_version: str | None,
        parsed_runtime_version: Version | None,
    ) -> None:
        self._runner = runner
        self._runtime_version = runtime_version
        self._parsed_runtime_version = parsed_runtime_version
        self._issues: list[CompatibilityIssue] = []

    def walk(self, message: Message) -> list[CompatibilityIssue]:
        """Traverses message from the root and returns collected issues."""
        self._walk_message(message, path_prefix="", inherited_runners=None)
        return self._issues

    def _walk_message(
        self,
        message: Message,
        path_prefix: str,
        inherited_runners: tuple[str, ...] | None,
    ) -> None:
        """Recursively walks populated fields.

        Capabilities follow strict unsupported-by-default semantics: fields
        without an explicit supported_on annotation inherit their parent path's
        rules only when an ancestor declared supported_on (and passed). When a
        field has no supported_on and no annotated ancestor, or fails its own
        supported_on check, traversal stops for that subtree so descendants do
        not emit duplicate issues.
        """
        if message.DESCRIPTOR.full_name in SKIPPED_MESSAGE_TYPES:
            return

        for field, value in message.ListFields():
            field_path = _join_field_path(path_prefix, field.name)
            check = self._check_field(field, field_path, inherited_runners)
            if check.stop_traversal:
                continue

            self._walk_field_value(
                field, value, field_path, check.effective_runners
            )

    def _check_field(
        self,
        field: FieldDescriptor,
        field_path: str,
        inherited_runners: tuple[str, ...] | None,
    ) -> _FieldCheckResult:
        """Checks field rules, enforcing unsupported-by-default at the root."""
        field_rules = SupportRules.from_field(field)
        if field_rules is None:
            if inherited_runners is None:
                self._record_incompatibility(
                    field_path=field_path, supported_runners=()
                )
                return _FieldCheckResult(stop_traversal=True)

            return _FieldCheckResult(
                stop_traversal=False, effective_runners=inherited_runners
            )

        return self._evaluate_rules(
            rules=field_rules,
            field_path=field_path,
            inherited_runners=inherited_runners,
        )

    def _record_incompatibility(
        self,
        field_path: str,
        supported_runners: tuple[str, ...],
        required_min_version: str | None = None,
        enum_value: str | None = None,
    ) -> None:
        """Builds and records a CompatibilityIssue for the target runtime."""
        issue = CompatibilityIssue(
            field_path=field_path,
            runner=self._runner,
            runtime_version=self._runtime_version,
            required_min_version=required_min_version,
            supported_runners=supported_runners,
            enum_value=enum_value,
        )
        self._issues.append(issue)

    def _evaluate_rules(
        self,
        rules: SupportRules,
        field_path: str,
        inherited_runners: tuple[str, ...] | None = None,
        enum_value: str | None = None,
    ) -> _FieldCheckResult:
        """Checks rules, records any issue, and returns the check result."""
        effective_runners = rules.resolve_effective_runners(inherited_runners)
        if not rules.supports_runner(self._runner):
            self._record_incompatibility(
                field_path=field_path,
                supported_runners=effective_runners,
                enum_value=enum_value,
            )
            return _FieldCheckResult(stop_traversal=True)

        if self._parsed_runtime_version is not None:
            min_entry = rules._required_min_version_entry(self._runner)

            if (
                min_entry is not None
                and self._parsed_runtime_version < min_entry[1]
            ):
                self._record_incompatibility(
                    field_path=field_path,
                    supported_runners=effective_runners,
                    required_min_version=min_entry[0],
                    enum_value=enum_value,
                )
                return _FieldCheckResult(stop_traversal=True)

        return _FieldCheckResult(
            stop_traversal=False, effective_runners=effective_runners
        )

    def _check_enum_number(
        self,
        enum_type: EnumDescriptor,
        number: int,
        field_path: str,
        inherited_runners: tuple[str, ...] | None,
    ) -> None:
        """Checks enum_value_supported_on for a populated enum integer value."""
        enum_val = enum_type.values_by_number.get(number)
        if enum_val is None:
            return

        enum_rules = SupportRules.from_enum_value(enum_val)
        if enum_rules is None:
            return

        self._evaluate_rules(
            rules=enum_rules,
            field_path=field_path,
            inherited_runners=inherited_runners,
            enum_value=enum_val.name,
        )

    def _walk_field_value(
        self,
        field: FieldDescriptor,
        value: Any,
        field_path: str,
        inherited_runners: tuple[str, ...] | None,
    ) -> None:
        """Dispatches traversal for map, repeated, or singular field values."""
        map_value_field = _get_map_value_field(field)
        if map_value_field is not None:
            self._walk_map_field(
                map_value_field, value, field_path, inherited_runners
            )
        elif _is_list_field(field):
            self._walk_repeated_field(
                field, value, field_path, inherited_runners
            )
        else:
            self._walk_scalar_value(field, value, field_path, inherited_runners)

    def _walk_map_field(
        self,
        value_field: FieldDescriptor,
        value: Any,
        field_path: str,
        inherited_runners: tuple[str, ...] | None,
    ) -> None:
        """Walks message or enum entries in a map field in sorted key order."""
        if not _is_traversable_field(value_field):
            return

        for key, entry_val in sorted(value.items(), key=lambda item: item[0]):
            self._walk_scalar_value(
                value_field,
                entry_val,
                _with_map_key(field_path, key),
                inherited_runners,
            )

    def _walk_repeated_field(
        self,
        field: FieldDescriptor,
        value: Any,
        field_path: str,
        inherited_runners: tuple[str, ...] | None,
    ) -> None:
        """Walks message or enum elements in a repeated field."""
        if not _is_traversable_field(field):
            return

        for index, item in enumerate(value):
            self._walk_scalar_value(
                field,
                item,
                _with_list_index(field_path, index),
                inherited_runners,
            )

    def _walk_scalar_value(
        self,
        field: FieldDescriptor,
        value: Any,
        field_path: str,
        inherited_runners: tuple[str, ...] | None,
    ) -> None:
        """Inspects a single message or enum value for compatibility."""
        if field.type == FieldDescriptor.TYPE_MESSAGE:
            self._walk_message(value, field_path, inherited_runners)
        elif (
            field.type == FieldDescriptor.TYPE_ENUM
            and field.enum_type is not None
        ):
            self._check_enum_number(
                field.enum_type, value, field_path, inherited_runners
            )


class RunnerCompatibilityValidator:
    """Validates pipeline fields and enum values against runner compatibility."""

    @staticmethod
    def validate(
        message: Message,
        runner: str,
        runtime_version: str | None = None,
    ) -> list[CompatibilityIssue]:
        """Checks whether populated fields and enum values support the target.

        Traverses populated fields and enum values along the parsed instance
        path using strict unsupported-by-default semantics. Top-level fields
        without explicit supported_on annotations are treated as unsupported;
        nested fields inherit support from their nearest annotated ancestor
        unless narrowed by field or enum value overrides.

        Args:
            message: Parsed protobuf message (e.g., OrchestrationPipeline).
            runner: Target runner identifier (e.g., "airflow").
            runtime_version: Optional target runtime version (e.g., "2.10.5"
                or "2.10.5+composer"). When None, only runner support is
                validated and minimum version checks are skipped.

        Returns:
            A list of CompatibilityIssue instances for each incompatible field
            path or enum value. Empty list if fully compatible.

        Raises:
            ValueError: If runner is not a non-empty string or runtime_version
                is malformed.
        """
        validated_runner = _validate_runner(runner)
        parsed_runtime_version = (
            _parse_version(runtime_version)
            if runtime_version is not None
            else None
        )
        walker = _CompatibilityWalker(
            runner=validated_runner,
            runtime_version=runtime_version,
            parsed_runtime_version=parsed_runtime_version,
        )
        return walker.walk(message)
