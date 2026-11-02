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
"""Lightweight standard-library CEL validator for orchestration pipelines."""

import ast
import functools
import re
import warnings
from dataclasses import dataclass
from typing import NamedTuple

ALLOWED_RUN_FIELDS = frozenset({"id", "trigger_time", "trigger_date"})
ALLOWED_ACTION_OUTPUT_FIELDS = frozenset({"value", "metadata"})
# Fields of a Pub/Sub message, the only event source so far. To be split per
# event source type when another source is added.
ALLOWED_EVENT_FIELDS = frozenset(
    {"data", "json", "attributes", "message_id", "publish_time", "ordering_key"}
)
ALLOWED_PIPELINE_ROOTS = frozenset({"parameters", "run", "outputs", "events"})

# Matches a closed single- or double-quoted string literal (including escapes).
_STR_LIT = r"'(?:\\.|[^'\\])*'|\"(?:\\.|[^\"\\])*\""
_CLOSED_STRING_RE = re.compile(_STR_LIT)
# Matches closed or unclosed string literals to mask/skip characters in quotes.
_SPAN_MASK_RE = re.compile(
    r"'(?:\\.|[^'\\])*(?:'|$)|\"(?:\\.|[^\"\\])*(?:\"|$)"
)
# Matches bracket key access like `obj["k"]` (excluding `in [...]` lists).
# Uses _SPAN_MASK_RE as an OR branch to ignore matches inside string literals.
_BRACKET_OR_STR_RE = re.compile(
    rf"(?<!\bin)(?<=[\w\]}}])\s*\[\s*({_STR_LIT})\s*\]"
    rf"|{_SPAN_MASK_RE.pattern}"
)
# Matches top-level CEL roots (`parameters`, `outputs`, `run`, `events`) or `has(`.
_CEL_ROOT_RE = re.compile(
    r"(?<![.\w])(?:parameters|outputs|run|events)\b|(?<!\.)\bhas\s*\("
)
# Matches `outputs.action_id` where the ID might contain hyphens
# (e.g., `outputs.my-task`). Uses _SPAN_MASK_RE as an OR branch to ignore
# matches inside string literals.
_OUTPUTS_DOT_REF_RE = re.compile(
    rf"{_SPAN_MASK_RE.pattern}|(?<![.\w])outputs\s*\.\s*([a-zA-Z0-9_-]+)"
)
# Matches top-level `has(...)` calls and captures the inner argument.
_HAS_CALL_RE = re.compile(r"(?<!\.)\bhas\s*\(([^()]*)\)")
# Matches a valid dotted field path inside `has(...)` (e.g., `outputs.a.value`).
_HAS_ARG_RE = re.compile(r"^\s*([a-zA-Z_]\w*(?:\s*\.\s*[a-zA-Z_]\w*)+)\s*$")
# Matches dotted identifier chains (e.g., `parameters.env`, `run.id`).
_CHAIN_RE = re.compile(r"(?<![.\w])([a-zA-Z_]\w*(?:\s*\.\s*[a-zA-Z_]\w*)*)")


@dataclass(frozen=True)
class CelExpressionAnalysis:
    """Structured analysis result for a validated CEL expression."""

    parameters: frozenset[str]
    run_fields: frozenset[str]
    output_actions: frozenset[str]
    guarded_output_actions: frozenset[str]
    events: frozenset[str] = frozenset()


def _is_valid_event_chain(parts: list[str], *, in_has: bool = False) -> bool:
    """Returns True if `parts` is a valid `events.<name>.<field>` reference.

    Args:
        parts: The segments of the reference: at least two, none empty.
        in_has: Whether the reference is the argument of `has(...)`.
    """
    if parts[0] != "events":
        return False
    if len(parts) == 2:
        return in_has
    field = parts[2]
    if field not in ALLOWED_EVENT_FIELDS:
        return False
    if field in ("data", "message_id", "publish_time", "ordering_key"):
        return len(parts) == 3
    if field == "attributes":
        return len(parts) in (3, 4) if in_has else len(parts) == 4
    return True


def _check_outputs_dot_ref(
    match: re.Match[str], *, warn: bool = True, stacklevel: int = 3
) -> str:
    action_id = match.group(1)
    if not action_id or action_id.isidentifier():
        return match.group(0)
    if warn:
        warnings.warn(
            f"Non-standard CEL syntax 'outputs.{action_id}'; "
            f'use outputs["{action_id}"] instead.',
            UserWarning,
            stacklevel=stacklevel,
        )
    return f'outputs["{action_id}"]'


class _DollarSpan(NamedTuple):
    """Scanned `${...}` span bounds and extracted inner expression."""

    start: int
    end: int
    is_closed: bool
    inner_expr: str


def _iter_dollar_spans(value: str) -> list[_DollarSpan]:
    """Scans `${...}` spans in `value`, ignoring braces inside string quotes."""
    spans: list[_DollarSpan] = []
    search_start = 0
    while (start := value.find("${", search_start)) != -1:
        masked_tail = _SPAN_MASK_RE.sub(
            lambda m: " " * len(m.group(0)), value[start + 2 :]
        )
        brace_depth = 1
        offset = 0
        while offset < len(masked_tail) and brace_depth > 0:
            char = masked_tail[offset]
            if char == "{":
                brace_depth += 1
            elif char == "}":
                brace_depth -= 1
            offset += 1
        span_end = start + 2 + offset
        is_closed = brace_depth == 0
        inner_end = span_end - 1 if is_closed else span_end
        inner_expr = value[start + 2 : inner_end]
        spans.append(_DollarSpan(start, span_end, is_closed, inner_expr))
        search_start = span_end
    return spans


def _span_has_cel_root(inner_expr: str) -> bool:
    return bool(_CEL_ROOT_RE.search(_CLOSED_STRING_RE.sub("''", inner_expr)))


def has_cel_reference(value: str) -> bool:
    """Returns True if `value` has a '${...}' span referencing a CEL root."""
    return (
        isinstance(value, str)
        and "${" in value
        and any(
            _span_has_cel_root(span.inner_expr)
            for span in _iter_dollar_spans(value)
        )
    )


def extract_cel_expression(
    value: str, *, require_cel_root: bool = True
) -> str | None:
    """Extracts the inner CEL expression from a full-string '${ ... }' value."""
    if not isinstance(value, str) or "${" not in value:
        return None
    stripped = value.strip()
    spans = _iter_dollar_spans(stripped)
    if len(spans) == 1:
        span = spans[0]
        if span.start == 0 and span.end == len(stripped) and span.is_closed:
            inner_stripped = span.inner_expr.strip()
            if not inner_stripped:
                raise ValueError(f"Empty CEL expression in '{value}'.")
            if not require_cel_root or _span_has_cel_root(inner_stripped):
                return inner_stripped
            return None

    relevant_spans = [
        span
        for span in spans
        if not require_cel_root or _span_has_cel_root(span.inner_expr)
    ]
    if not relevant_spans:
        return None
    if not all(span.is_closed for span in relevant_spans):
        raise ValueError(f"Unclosed '${{...}}' expression in '{value}'.")
    raise ValueError(
        f"Mid-string interpolation is not supported in '{value}'. Wrap the "
        "entire value in '${ ... }' and use CEL '+' concatenation."
    )


def normalize_cel_expression(
    raw_expr: str, *, warn: bool = False, _stacklevel: int = 3
) -> str:
    """Unwraps `${ ... }` and normalizes non-identifier `outputs.<id>` refs."""
    if not isinstance(raw_expr, str) or not (expr := raw_expr.strip()):
        raise ValueError("CEL expression must be a non-empty string.")
    if expr.startswith("${"):
        expr = extract_cel_expression(expr, require_cel_root=False) or ""
    return _OUTPUTS_DOT_REF_RE.sub(
        functools.partial(
            _check_outputs_dot_ref, warn=warn, stacklevel=_stacklevel
        ),
        expr,
    )


def validate_and_analyze_cel(
    raw_expr: str, *, warn: bool = True
) -> CelExpressionAnalysis:
    """Validates pipeline root references and extracts referenced symbols."""
    normalized = normalize_cel_expression(raw_expr, warn=warn, _stacklevel=4)

    key_table: dict[str, str] = {}

    def _intern_or_mask(match: re.Match[str]) -> str:
        string_literal = match.group(1)
        if string_literal is None:
            return "''"
        token = f"__op_key_{len(key_table)}__"
        key_table[token] = ast.literal_eval(string_literal)
        return f".{token}"

    tokenized_expr = re.sub(
        r"\s*\.\s*", ".", _BRACKET_OR_STR_RE.sub(_intern_or_mask, normalized)
    )
    referenced_params: set[str] = set()
    run_fields: set[str] = set()
    output_actions: set[str] = set()
    guarded_actions: set[str] = set()
    referenced_events: set[str] = set()

    reference_chains: list[tuple[list[str], bool]] = []
    for raw_arg in _HAS_CALL_RE.findall(tokenized_expr):
        arg_match = _HAS_ARG_RE.match(raw_arg)
        if arg_match:
            reference_chains.append((arg_match.group(1).split("."), True))

    # Replace `has(...)` calls and strip `<func>(` prefixes so `_CHAIN_RE`
    # inspects function arguments without matching function names.
    cleaned_expr = re.sub(
        r"\.?[a-zA-Z_]\w*\s*\(",
        "(",
        _HAS_CALL_RE.sub("true", tokenized_expr),
    )
    for chain_match in _CHAIN_RE.finditer(cleaned_expr):
        reference_chains.append((chain_match.group(1).split("."), False))

    for raw_segments, is_guarded_by_has in reference_chains:
        segments = [key_table.get(part, part) for part in raw_segments]
        root = segments[0]
        if root not in ALLOWED_PIPELINE_ROOTS:
            continue
        if all(segments) and len(segments) >= 2:
            if root == "parameters":
                referenced_params.add(segments[1])
                continue
            if (
                root == "run"
                and len(segments) == 2
                and segments[1] in ALLOWED_RUN_FIELDS
            ):
                run_fields.add(segments[1])
                continue
            if root == "outputs" and (
                (is_guarded_by_has and len(segments) == 2)
                or (
                    len(segments) >= 3
                    and segments[2] in ALLOWED_ACTION_OUTPUT_FIELDS
                )
            ):
                output_actions.add(segments[1])
                if is_guarded_by_has:
                    guarded_actions.add(segments[1])
                continue
            if _is_valid_event_chain(segments, in_has=is_guarded_by_has):
                referenced_events.add(segments[1])
                continue
        reference_path = ".".join(segments)
        raise ValueError(
            f"Invalid 'has()' argument '{reference_path}' in '{normalized}'."
            if is_guarded_by_has
            else (
                f"Invalid or unknown reference '{reference_path}' "
                f"in CEL: '{normalized}'."
            )
        )

    return CelExpressionAnalysis(
        parameters=frozenset(referenced_params),
        run_fields=frozenset(run_fields),
        output_actions=frozenset(output_actions),
        guarded_output_actions=frozenset(guarded_actions),
        events=frozenset(referenced_events),
    )
