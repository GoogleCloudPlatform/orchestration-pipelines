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
"""Lexical SQL tokenizer and BigQuery / Dataproc SQL validation."""

from __future__ import annotations

import bisect
import dataclasses
import re
import unicodedata
from collections.abc import Callable, Mapping, Sequence
from enum import StrEnum
from typing import Any, TypeAlias, overload

__all__ = [
    "BQ_DEST_PART_NAMES",
    "JINJA_BLOCK_DELIMITERS",
    "SqlDialect",
    "SqlToken",
    "SqlTokenKind",
    "extract_bq_query_params",
    "interpolate_bq_query_params",
    "scan_sql_tokens",
    "validate_bq_destination_table_dict",
    "validate_dataproc_sql_variables",
]

BQ_DEST_PART_NAMES = ("projectId", "datasetId", "tableId")
JINJA_BLOCK_DELIMITERS = (("{{", "}}"), ("{%", "%}"), ("{#", "#}"))
_JINJA_OPEN_TOKENS = tuple(open_tok for open_tok, _ in JINJA_BLOCK_DELIMITERS)

_DOLLAR_QUOTED_TAG_PATTERN = r"\$[A-Za-z]*\$"
_GOOGLE_SQL_NON_CODE_START_RE = re.compile(r"--|/\*|[#'\"`]")
# Keep [a-zA-Z0-9_] in sync with _is_ascii_ident_char (Spark ASCII IDENTIFIER).
_SPARK_SQL_NON_CODE_START_RE = re.compile(
    r"--|/\*(?!\+)|(?<![a-zA-Z0-9_])[rR]['\"]"
    rf"|{_DOLLAR_QUOTED_TAG_PATTERN}|['\"`]"
)
_GOOGLE_SQL_LINE_COMMENT_END_RE = re.compile(r"\r\n|\r|\n")
_SPARK_SQL_LINE_COMMENT_END_RE = re.compile(r"(?<!\\)\n|\r\n|\r")
_DOLLAR_QUOTED_TAG_RE = re.compile(_DOLLAR_QUOTED_TAG_PATTERN)
_BLOCK_COMMENT_NO_HINT_DELIM_RE = re.compile(r"/\*(?!\+)|\*/")
_BLOCK_COMMENT_DELIM_RE = re.compile(r"/\*|\*/")

# Mirrors SqlAction.params map_key_regex, disallowing '.' and ':'.
_SQL_KEY_PATTERN = r"[a-zA-Z0-9_-]+"
_SQL_PARAM_RE = re.compile(rf"\$\{{({_SQL_KEY_PATTERN})\}}")
_MAX_SQL_IDENTIFIER_LENGTH = 1024
_MAX_ERROR_VALUE_LENGTH = 100
_BQ_PROJECT_ID_RE = re.compile(
    r"""
    (?:[a-z0-9](?:[a-z0-9.-]{0,126}[a-z0-9])?:)?  # Optional domain prefix
    [a-z][a-z0-9-]{4,28}[a-z0-9]                    # Standard GCP project ID
    | [0-9]{1,20}                                   # Legacy numeric project ID
    """,
    re.VERBOSE,
)
_BQ_DATASET_ID_RE = re.compile(r"[a-zA-Z0-9_]+")
_BQ_PARTITION_DECORATOR_RE = re.compile(r"-?[0-9]+|__NULL__|__UNPARTITIONED__")
_SQL_IDENT_UNICODE_PREFIXES = ("L", "M", "N")
_SQL_IDENT_UNICODE_CATEGORIES = frozenset({"Pc", "Pd", "Zs"})
_UNQUOTED_SQL_VALUE_RE = re.compile(
    r"""
    -?[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?                 # Numeric literal
    | [a-zA-Z_][a-zA-Z0-9_]*(?:\.[a-zA-Z_][a-zA-Z0-9_]*){0,3}  # Unquoted ident
    """,
    re.VERBOSE,
)
# Unicode Cc/Zl/Zp control and line-separator code points plus
# quote, escape, and shell-metacharacter symbols.
_UNSAFE_SQL_STRING_RE = re.compile(r"[\x00-\x1f\x7f-\x9f\u2028\u2029'\"`\\;|&]")
# Always checked in Dataproc baseline validation to prevent Spark / Hive
# VariableSubstitution (recursive expansion in Spark ConfigReader and up to 40
# passes in Hive / spark-sql CLI) from reconstructing '${env:...}',
# '${system:...}', or '${hiveconf:...}' across adjacent placeholders or
# template characters.
_DATAPROC_VAR_DELIM_RE = re.compile(r"[${}]")
# Checked when inline SQL context is unavailable (for example, query is None
# for a remote GCS query_file_uri) or for variables unreferenced by inline SQL.
_DATAPROC_REMOTE_COMMENT_RE = re.compile(r"--|/\*|\*/")
_DATAPROC_SQL_KEY_RE = re.compile(_SQL_KEY_PATTERN)
_DATAPROC_SQL_VAR_RE = re.compile(
    rf"\$\{{(?:(?:hivevar|hiveconf|spark|sparkconf):)?({_SQL_KEY_PATTERN})\}}"
)


class SqlDialect(StrEnum):
    """SQL dialects supported by ``scan_sql_tokens``.

    In ``SPARK_SQL``:

    - ``"..."`` is always emitted as ``SqlTokenKind.STRING_LITERAL``
      (matching Spark's ``DOUBLEQUOTED_STRING`` lexer boundaries, even when
      ``spark.sql.ansi.doubleQuotedIdentifiers=true`` parses it as an
      identifier).
    - Dollar-quoted tags follow Apache Spark's ``SqlBaseLexer.g4``
      (``$[A-Za-z]*$``).
    - Nested ``/*+`` inside ``/* ... */`` does not increment comment nesting
      depth (matching released Apache Spark through 4.2.0; upstream
      ``master`` uses ``NESTED_BRACKETED_COMMENT``, where it does nest), so
      security-sensitive callers should fail closed on block ``COMMENT``
      tokens where ``"/*+" in token.text[2:]``.
    """

    GOOGLE_SQL = "googlesql"
    SPARK_SQL = "spark_sql"


@dataclasses.dataclass(frozen=True, slots=True)
class _DialectLexerConfig:
    non_code_start_re: re.Pattern[str]
    line_comment_openers: tuple[str, ...]
    line_comment_end_re: re.Pattern[str]
    nested_block_comment_delim_re: re.Pattern[str] | None
    exclude_hint_comments: bool
    triple_quoted_strings: bool
    unescaped_raw_strings: bool
    dollar_quoted_strings: bool
    string_allow_doubled: bool
    backtick_allow_backslash: bool
    backtick_allow_doubled: bool


_DIALECT_LEXER_CONFIGS: Mapping[SqlDialect, _DialectLexerConfig] = {
    SqlDialect.GOOGLE_SQL: _DialectLexerConfig(
        non_code_start_re=_GOOGLE_SQL_NON_CODE_START_RE,
        line_comment_openers=("#", "--"),
        line_comment_end_re=_GOOGLE_SQL_LINE_COMMENT_END_RE,
        nested_block_comment_delim_re=None,
        exclude_hint_comments=False,
        triple_quoted_strings=True,
        # GoogleSQL raw strings still pair `\` with the next char, so `\'`
        # cannot terminate `r'...'` (unlike Spark SQL).
        unescaped_raw_strings=False,
        dollar_quoted_strings=False,
        string_allow_doubled=False,
        backtick_allow_backslash=True,
        backtick_allow_doubled=False,
    ),
    SqlDialect.SPARK_SQL: _DialectLexerConfig(
        non_code_start_re=_SPARK_SQL_NON_CODE_START_RE,
        line_comment_openers=("--",),
        line_comment_end_re=_SPARK_SQL_LINE_COMMENT_END_RE,
        nested_block_comment_delim_re=_BLOCK_COMMENT_NO_HINT_DELIM_RE,
        exclude_hint_comments=True,
        triple_quoted_strings=False,
        unescaped_raw_strings=True,
        dollar_quoted_strings=True,
        string_allow_doubled=True,
        backtick_allow_backslash=False,
        backtick_allow_doubled=True,
    ),
}


def _is_ascii_ident_char(ch: str) -> bool:
    # Must stay in sync with [a-zA-Z0-9_] (Spark ASCII IDENTIFIER class).
    return ch.isascii() and (ch.isalnum() or ch == "_")


class SqlTokenKind(StrEnum):
    """Lexical token kinds produced by ``scan_sql_tokens``."""

    CODE = "code"
    BACKTICK_IDENT = "backtick_ident"
    STRING_LITERAL = "string_literal"
    COMMENT = "comment"


@dataclasses.dataclass(frozen=True, slots=True)
class SqlToken:
    """Contiguous lexical slice of a SQL string."""

    kind: SqlTokenKind
    text: str
    is_closed: bool = True


class _SqlScanner:
    """Single-pass O(N) lexical scanner over a SQL query string."""

    def __init__(
        self, query: str, *, dialect: SqlDialect = SqlDialect.GOOGLE_SQL
    ) -> None:
        self._query = query
        self._length = len(query)
        self._idx: int = 0
        self._config = _DIALECT_LEXER_CONFIGS[SqlDialect(dialect)]

    def scan(self) -> list[SqlToken]:
        """Splits the SQL query into contiguous lexical tokens."""
        tokens: list[SqlToken] = []

        while self._idx < self._length:
            kind, end, is_closed = self._scan_next_token()
            tokens.append(
                SqlToken(kind, self._query[self._idx : end], is_closed)
            )
            self._idx = end

        return tokens

    def _scan_code(self) -> int:
        match = self._config.non_code_start_re.search(
            self._query, self._idx + 1
        )
        return match.start() if match is not None else self._length

    def _scan_quoted(
        self,
        delim: str,
        *,
        start_idx: int | None = None,
        allow_backslash: bool = True,
        allow_doubled: bool = False,
    ) -> tuple[int, bool]:
        delim_len = len(delim)
        idx = self._idx + delim_len if start_idx is None else start_idx

        while idx < self._length:
            if allow_backslash and self._query[idx] == "\\":
                idx += 2
                continue

            if self._query.startswith(delim, idx):
                if allow_doubled and self._query.startswith(
                    delim, idx + delim_len
                ):
                    idx += 2 * delim_len
                    continue

                return idx + delim_len, True

            idx += 1

        return self._length, False

    def _scan_nested_block_comment(
        self, delim_re: re.Pattern[str]
    ) -> tuple[int, bool]:
        # Released Apache Spark's SqlBaseLexer.g4 (through 4.2.0) uses a single
        # recursive BRACKETED_COMMENT rule guarded by `{!isHint()}?`, so
        # nested `/*+` does not increase nesting depth. (Upstream Spark master
        # introduced NESTED_BRACKETED_COMMENT, where nested `/*+` does nest.)
        # Keeping the scanner accurate for releases and total here lets callers
        # fail closed on nested `/*+` inside block comments across future
        # Spark releases.
        idx = self._idx + 2
        depth = 1

        while depth > 0:
            match = delim_re.search(self._query, idx)
            if match is None:
                return self._length, False

            depth += 1 if match.group(0) == "/*" else -1
            idx = match.end()

        return idx, True

    def _scan_comment(self) -> tuple[int, bool] | None:
        for opener in self._config.line_comment_openers:
            if self._query.startswith(opener, self._idx):
                match = self._config.line_comment_end_re.search(
                    self._query, self._idx + len(opener)
                )
                return (
                    match.end() if match is not None else self._length,
                    True,
                )

        if self._query.startswith("/*", self._idx) and not (
            self._config.exclude_hint_comments
            and self._query.startswith("/*+", self._idx)
        ):
            if self._config.nested_block_comment_delim_re is not None:
                return self._scan_nested_block_comment(
                    self._config.nested_block_comment_delim_re
                )

            pos = self._query.find("*/", self._idx + 2)
            return (pos + 2, True) if pos != -1 else (self._length, False)

        return None

    def _is_unescaped_raw_string_start(self) -> bool:
        if not self._config.unescaped_raw_strings:
            return False

        if self._idx + 1 >= self._length:
            return False

        if self._query[self._idx] not in ("r", "R"):
            return False

        if self._query[self._idx + 1] not in ("'", '"'):
            return False

        return self._idx == 0 or not _is_ascii_ident_char(
            self._query[self._idx - 1]
        )

    def _scan_dollar_quoted_string(self) -> tuple[int, bool] | None:
        if (
            not self._config.dollar_quoted_strings
            or self._query[self._idx] != "$"
        ):
            return None

        tag_match = _DOLLAR_QUOTED_TAG_RE.match(self._query, self._idx)
        if tag_match is None:
            return None

        tag = tag_match.group(0)
        pos = self._query.find(tag, tag_match.end())
        return (pos + len(tag), True) if pos != -1 else (self._length, False)

    def _scan_sql_token(self) -> tuple[SqlTokenKind, int, bool]:
        if self._is_unescaped_raw_string_start():
            end, is_closed = self._scan_quoted(
                self._query[self._idx + 1],
                start_idx=self._idx + 2,
                allow_backslash=False,
                allow_doubled=False,
            )
            return SqlTokenKind.STRING_LITERAL, end, is_closed

        dollar_string = self._scan_dollar_quoted_string()
        if dollar_string is not None:
            end, is_closed = dollar_string
            return SqlTokenKind.STRING_LITERAL, end, is_closed

        ch = self._query[self._idx]
        match ch:
            case "'" | '"' if (
                self._config.triple_quoted_strings
                and self._query.startswith(ch * 3, self._idx)
            ):
                end, is_closed = self._scan_quoted(
                    ch * 3, allow_backslash=True, allow_doubled=False
                )
                return SqlTokenKind.STRING_LITERAL, end, is_closed

            case "'" | '"':
                end, is_closed = self._scan_quoted(
                    ch,
                    allow_backslash=True,
                    allow_doubled=self._config.string_allow_doubled,
                )
                return SqlTokenKind.STRING_LITERAL, end, is_closed

            case "`":
                end, is_closed = self._scan_quoted(
                    ch,
                    allow_backslash=self._config.backtick_allow_backslash,
                    allow_doubled=self._config.backtick_allow_doubled,
                )
                return SqlTokenKind.BACKTICK_IDENT, end, is_closed

            case _:
                return SqlTokenKind.CODE, self._scan_code(), True

    def _scan_next_token(self) -> tuple[SqlTokenKind, int, bool]:
        comment = self._scan_comment()
        if comment is not None:
            end, is_closed = comment
            return SqlTokenKind.COMMENT, end, is_closed

        return self._scan_sql_token()


def scan_sql_tokens(
    query: str, *, dialect: SqlDialect = SqlDialect.GOOGLE_SQL
) -> list[SqlToken]:
    """Lexically scans SQL into code, identifier, string, and comment tokens.

    See ``SqlDialect`` for dialect-specific lexing rules and caveats.

    Args:
        query: SQL string to tokenize.
        dialect: SQL dialect rules governing comments, quotes, raw strings,
            and backticks. Defaults to ``SqlDialect.GOOGLE_SQL``.

    Raises:
        ValueError: If ``dialect`` is not a valid ``SqlDialect``.
    """
    return _SqlScanner(query, dialect=dialect).scan()


def _format_value_for_error(
    value: Any, *, max_len: int = _MAX_ERROR_VALUE_LENGTH
) -> str:
    """Formats a parameter value concisely for validation error messages."""
    if not isinstance(value, str) or len(value) <= max_len:
        return repr(value)
    return f"{value[:max_len]!r}... ({len(value)} chars)"


def _is_valid_bq_project_id(value: str) -> bool:
    """Checks whether ``value`` matches GCP project ID syntax."""
    return bool(_BQ_PROJECT_ID_RE.fullmatch(value))


def _is_valid_bq_dataset_id(value: str) -> bool:
    """Checks whether ``value`` matches BigQuery dataset ID syntax."""
    return len(value) <= _MAX_SQL_IDENTIFIER_LENGTH and bool(
        _BQ_DATASET_ID_RE.fullmatch(value)
    )


def _has_valid_sql_ident_chars(value: str, *, extra_chars: str = "") -> bool:
    """Checks BigQuery / SQL identifier Unicode character allowlist."""
    return all(
        (cat := unicodedata.category(ch))[0] in _SQL_IDENT_UNICODE_PREFIXES
        or cat in _SQL_IDENT_UNICODE_CATEGORIES
        or ch in extra_chars
        for ch in value
    )


def _exceeds_max_utf8_bytes(
    value: str, *, max_bytes: int = _MAX_SQL_IDENTIFIER_LENGTH
) -> bool:
    """Checks whether ``value`` exceeds ``max_bytes`` when UTF-8 encoded."""
    return len(value) > max_bytes or len(value.encode("utf-8")) > max_bytes


def _is_valid_bq_table_id(value: str) -> bool:
    """Checks whether ``value`` matches BigQuery table ID and partition syntax."""
    if not value or _exceeds_max_utf8_bytes(value):
        return False
    base_name, sep, decorator = value.partition("$")
    if sep and not _BQ_PARTITION_DECORATOR_RE.fullmatch(decorator):
        return False
    if not base_name or not base_name.strip():
        return False
    return _has_valid_sql_ident_chars(base_name)


_BQ_DEST_PART_VALIDATORS: Mapping[str, Callable[[str], bool]] = {
    "projectId": _is_valid_bq_project_id,
    "datasetId": _is_valid_bq_dataset_id,
    "tableId": _is_valid_bq_table_id,
}


def _validate_bq_destination_part(name: str, value: Any) -> None:
    """Validates a single BigQuery ``destinationTable`` segment."""
    validator = _BQ_DEST_PART_VALIDATORS[name]
    if not isinstance(value, str) or not validator(value):
        raise ValueError(
            f"Invalid BigQuery destinationTable part '{name}': "
            f"{_format_value_for_error(value)}."
        )


def validate_bq_destination_table_dict(
    dest: Mapping[str, Any], *, allow_jinja: bool = False
) -> None:
    """Validates BigQuery ``destinationTable`` mapping parts."""
    for name in BQ_DEST_PART_NAMES:
        value = dest.get(name)
        if (
            allow_jinja
            and isinstance(value, str)
            and any(tok in value for tok in _JINJA_OPEN_TOKENS)
        ):
            continue
        _validate_bq_destination_part(name, value)


def extract_bq_query_params(
    query_config: Mapping[str, Any],
) -> dict[str, Any]:
    """Extracts BigQuery query parameter values keyed by parameter name."""
    return {
        item["name"]: (
            pv.get("value")
            if isinstance(pv := item.get("parameterValue"), Mapping)
            else None
        )
        for item in (query_config.get("queryParameters") or ())
        if isinstance(item, Mapping) and isinstance(item.get("name"), str)
    }


@overload
def interpolate_bq_query_params(configuration: None) -> None: ...


@overload
def interpolate_bq_query_params(
    configuration: Mapping[str, Any],
) -> Mapping[str, Any]: ...


def interpolate_bq_query_params(
    configuration: Mapping[str, Any] | None,
) -> Mapping[str, Any] | None:
    """Returns ``configuration`` with ``${key}`` placeholders replaced in SQL.

    Returns the original ``configuration`` object unchanged when it has no
    replaceable placeholders or matching parameters.
    """
    if not isinstance(configuration, Mapping):
        return configuration

    query_config = configuration.get("query")
    if not isinstance(query_config, Mapping):
        return configuration

    query = query_config.get("query")
    if not isinstance(query, str) or "${" not in query:
        return configuration

    params = extract_bq_query_params(query_config)
    if not params:
        return configuration

    rendered = "".join(
        _interpolate_bq_token(token, params) for token in scan_sql_tokens(query)
    )
    if rendered == query:
        return configuration

    new_query_config = {**query_config, "query": rendered}
    if rendered.strip().upper().startswith("CREATE"):
        new_query_config.pop("writeDisposition", None)
        new_query_config.pop("createDisposition", None)

    return {**configuration, "query": new_query_config}


def _validate_bq_backtick_param(name: str, value: str) -> None:
    """Validates a ``${param}`` value inside a backticked BQ identifier."""
    if _exceeds_max_utf8_bytes(value):
        raise ValueError(
            f"Invalid BigQuery identifier parameter '{name}': "
            f"exceeds {_MAX_SQL_IDENTIFIER_LENGTH} UTF-8 bytes."
        )

    base, sep, decorator = value.partition("$")
    if sep and not _BQ_PARTITION_DECORATOR_RE.fullmatch(decorator):
        raise ValueError(
            f"Invalid BigQuery partition decorator in parameter '{name}': "
            f"{_format_value_for_error(value)}."
        )

    if not _has_valid_sql_ident_chars(base, extra_chars=".:"):
        raise ValueError(
            f"Invalid BigQuery identifier parameter '{name}': "
            f"{_format_value_for_error(value)}."
        )


def _validate_bq_string_param(name: str, value: str) -> None:
    """Validates a ``${param}`` value interpolated inside a SQL string."""
    if _UNSAFE_SQL_STRING_RE.search(value):
        raise ValueError(
            f"Invalid SQL string parameter '{name}': "
            f"{_format_value_for_error(value)}."
        )


def _validate_sql_code_param(name: str, value: str) -> None:
    """Validates an unquoted ``${param}`` value interpolated in SQL code."""
    if len(value) > _MAX_SQL_IDENTIFIER_LENGTH:
        raise ValueError(
            f"Invalid SQL unquoted parameter '{name}': "
            f"exceeds {_MAX_SQL_IDENTIFIER_LENGTH} characters."
        )

    if not value or not _UNQUOTED_SQL_VALUE_RE.fullmatch(value):
        raise ValueError(
            f"Invalid SQL unquoted parameter '{name}': "
            f"{_format_value_for_error(value)}."
        )


_BQ_TOKEN_VALIDATORS: Mapping[SqlTokenKind, Callable[[str, str], None]] = {
    SqlTokenKind.BACKTICK_IDENT: _validate_bq_backtick_param,
    SqlTokenKind.STRING_LITERAL: _validate_bq_string_param,
    SqlTokenKind.CODE: _validate_sql_code_param,
}


def _validate_rendered_bq_backtick(rendered: str) -> None:
    """Rejects empty or malformed segments in rendered backtick identifiers."""
    inner = rendered.removeprefix("`").removesuffix("`")
    if not inner:
        raise ValueError(
            "BigQuery backtick identifier cannot be empty after interpolation."
        )

    # Mask untouched `${key}` placeholders so `$` is not read as a partition.
    check_inner = _SQL_PARAM_RE.sub("_", inner)
    base, sep, decorator = check_inner.partition("$")
    if sep and (
        not base.strip() or not _BQ_PARTITION_DECORATOR_RE.fullmatch(decorator)
    ):
        raise ValueError(
            "Invalid BigQuery backtick identifier after interpolation."
        )

    if any(
        not part.strip() for seg in base.split(".") for part in seg.split(":")
    ):
        raise ValueError(
            "BigQuery backtick identifier cannot contain empty segments "
            "after interpolation."
        )


def _substitute_bq_placeholders(
    text: str,
    params: Mapping[str, Any],
    validator: Callable[[str, str], None],
) -> tuple[str, bool]:
    """Substitutes matching ``${key}`` placeholders after validation."""
    replaced = False

    def _replace(match: re.Match[str]) -> str:
        nonlocal replaced
        key = match.group(1)
        value = params.get(key)
        if value is None:
            return match.group(0)

        str_value = str(value)
        validator(key, str_value)
        replaced = True
        return str_value

    return _SQL_PARAM_RE.sub(_replace, text), replaced


def _validate_rendered_bq_token(kind: SqlTokenKind, rendered: str) -> None:
    """Verifies substitution preserved a single closed lexical SQL token."""
    tokens = scan_sql_tokens(rendered)
    if (
        len(tokens) != 1
        or tokens[0].kind is not kind
        or not tokens[0].is_closed
        or tokens[0].text != rendered
    ):
        raise ValueError(
            "SQL parameter interpolation altered lexical token boundaries "
            f"for {kind.value} token."
        )


def _interpolate_bq_token(token: SqlToken, params: Mapping[str, Any]) -> str:
    """Validates and interpolates ``${key}`` placeholders in ``token``."""
    validator = _BQ_TOKEN_VALIDATORS.get(token.kind)
    if validator is None or "${" not in token.text:
        return token.text

    rendered, replaced = _substitute_bq_placeholders(
        token.text, params, validator
    )
    if replaced:
        _validate_rendered_bq_token(token.kind, rendered)
        if token.kind is SqlTokenKind.BACKTICK_IDENT:
            _validate_rendered_bq_backtick(rendered)

    return rendered


def _validate_dataproc_sql_var_baseline(
    name: Any, value: Any, *, allow_comment_delims: bool = False
) -> tuple[str, str]:
    """Validates baseline safety rules for a Dataproc SQL variable."""
    if not isinstance(name, str) or not _DATAPROC_SQL_KEY_RE.fullmatch(name):
        raise ValueError(
            "Invalid Dataproc SQL variable name: "
            f"{_format_value_for_error(name)}."
        )

    # Intentionally stricter than SqlAction.params's map_value_regex: also
    # rejects '"', '\', control/line-separator chars, and '$', '{', '}' (even
    # in single-quoted inline values), plus empty values to prevent
    # adjacent-character bridging (such as '-${x}-' -> '--' or
    # '${env:${x}SECRET}') when SQL context is unavailable and to avoid
    # zero-width spans during inline validation.
    if (
        not isinstance(value, str)
        or not value
        or _UNSAFE_SQL_STRING_RE.search(value)
        or _DATAPROC_VAR_DELIM_RE.search(value)
        or (
            not allow_comment_delims
            and _DATAPROC_REMOTE_COMMENT_RE.search(value)
        )
    ):
        raise ValueError(
            f"Invalid Dataproc SQL variable '{name}': "
            f"{_format_value_for_error(value)}."
        )

    return name, value


def _validate_dataproc_backtick_var(name: str, value: str) -> None:
    """Validates a Dataproc SQL ``${var}`` value inside backticks."""
    if _exceeds_max_utf8_bytes(value):
        raise ValueError(
            f"Invalid Dataproc SQL identifier variable '{name}': "
            f"exceeds {_MAX_SQL_IDENTIFIER_LENGTH} UTF-8 bytes."
        )

    if not value.strip() or not _has_valid_sql_ident_chars(
        value, extra_chars=".:"
    ):
        raise ValueError(
            f"Invalid Dataproc SQL identifier variable '{name}': "
            f"{_format_value_for_error(value)}."
        )


def _validate_dataproc_block_comment_var(name: str, value: str) -> None:
    """Rejects ``/*`` or ``*/`` inside Dataproc SQL block comment variables."""
    if _BLOCK_COMMENT_DELIM_RE.search(value):
        raise ValueError(
            f"Invalid Dataproc SQL comment variable '{name}': "
            f"{_format_value_for_error(value)}."
        )


_DATAPROC_TOKEN_VALIDATORS: Mapping[
    SqlTokenKind, Callable[[str, str], None]
] = {
    SqlTokenKind.BACKTICK_IDENT: _validate_dataproc_backtick_var,
    SqlTokenKind.CODE: _validate_sql_code_param,
}


def _validate_rendered_dataproc_backtick(rendered: str) -> None:
    """Rejects empty or dot-malformed segments in Spark backtick idents."""
    inner = rendered.removeprefix("`").removesuffix("`")
    if any(not seg.strip() for seg in inner.split(".")):
        raise ValueError(
            "Dataproc SQL backtick identifier cannot contain empty "
            "segments after substitution."
        )


_Span: TypeAlias = tuple[int, int]


@dataclasses.dataclass(frozen=True, slots=True)
class _TokenSubstitution:
    """Result of substituting Dataproc placeholders within one SQL token."""

    rendered: str
    rendered_spans: tuple[_Span, ...] = ()
    raw_spans: tuple[_Span, ...] = ()


def _has_overlapping_span(
    start: int,
    end: int,
    spans: Sequence[_Span],
    span_ends: Sequence[int],
) -> bool:
    """Returns whether ``[start, end)`` overlaps any sorted span."""
    idx = bisect.bisect_right(span_ends, start)
    return idx < len(spans) and spans[idx][0] < end


def _check_nested_dataproc_placeholders(
    rendered: str, replaced_spans: Sequence[_Span]
) -> None:
    """Rejects nested placeholders formed across substituted spans."""
    i = rendered.find("${")
    if i == -1:
        return

    span_ends = [end for _, end in replaced_spans]
    open_starts: list[int] = []
    length = len(rendered)

    while i < length:
        ch = rendered[i]
        if ch == "$" and i + 1 < length and rendered[i + 1] == "{":
            open_starts.append(i)
            i += 2
            continue

        if ch == " ":
            open_starts.clear()
        elif ch == "}" and open_starts:
            outer_start = open_starts[0]
            open_starts.pop()
            if _has_overlapping_span(
                outer_start, i + 1, replaced_spans, span_ends
            ):
                raise ValueError(
                    "Dataproc SQL variable substitution formed a nested "
                    "placeholder."
                )

        i += 1


def _check_dataproc_block_comment_delims(
    rendered: str, replaced_spans: Sequence[_Span]
) -> None:
    """Rejects block comment delimiters formed across substituted spans."""
    span_ends = [end for _, end in replaced_spans]
    for match in _BLOCK_COMMENT_DELIM_RE.finditer(rendered[2:-2]):
        if _has_overlapping_span(
            match.start() + 2, match.end() + 2, replaced_spans, span_ends
        ):
            raise ValueError(
                "Dataproc SQL variable substitution formed a block comment "
                "delimiter."
            )


def _substitute_dataproc_placeholders(
    text: str,
    validated: Mapping[str, str],
    validator: Callable[[str, str], None] | None,
    referenced_keys: set[str],
) -> _TokenSubstitution:
    """Substitutes Dataproc placeholders and returns rendered and raw spans."""
    parts: list[str] = []
    rendered_spans: list[_Span] = []
    raw_spans: list[_Span] = []
    last_end = 0
    out_len = 0

    for match in _DATAPROC_SQL_VAR_RE.finditer(text):
        key = match.group(1)
        value = validated.get(key)
        if value is None:
            continue

        if validator is not None:
            validator(key, value)
        referenced_keys.add(key)

        prefix = text[last_end : match.start()]
        parts.append(prefix)
        out_start = out_len + len(prefix)
        out_end = out_start + len(value)
        parts.append(value)
        rendered_spans.append((out_start, out_end))
        raw_spans.append(match.span())
        out_len = out_end
        last_end = match.end()

    if not rendered_spans:
        return _TokenSubstitution(text)

    parts.append(text[last_end:])
    return _TokenSubstitution(
        rendered="".join(parts),
        rendered_spans=tuple(rendered_spans),
        raw_spans=tuple(raw_spans),
    )


def _validate_dataproc_sql_token(
    token: SqlToken,
    validated: Mapping[str, str],
    referenced_keys: set[str],
) -> _TokenSubstitution:
    """Validates and substitutes Dataproc SQL variables within ``token``."""
    if "${" not in token.text:
        return _TokenSubstitution(token.text)

    validator = (
        _validate_dataproc_block_comment_var
        if token.kind is SqlTokenKind.COMMENT and token.text.startswith("/*")
        else _DATAPROC_TOKEN_VALIDATORS.get(token.kind)
    )
    sub = _substitute_dataproc_placeholders(
        token.text, validated, validator, referenced_keys
    )
    if sub.rendered_spans and token.kind is SqlTokenKind.BACKTICK_IDENT:
        _validate_rendered_dataproc_backtick(sub.rendered)

    return sub


def _normalize_dataproc_queries(
    query: str | Sequence[str] | None,
) -> list[str]:
    """Normalizes and validates inline Dataproc SQL query input."""
    if query is None:
        return []

    if isinstance(query, str):
        query = query.strip()
        return [query] if query else []

    if isinstance(query, Sequence) and not isinstance(
        query, (bytes, bytearray, memoryview)
    ):
        queries: list[str] = []
        for item in query:
            if not isinstance(item, str):
                raise ValueError(
                    "Dataproc SQL query sequence elements must be str, got "
                    f"{type(item).__name__}."
                )

            if item.strip():
                queries.append(item)

        return queries

    raise ValueError(
        "Dataproc SQL query must be str, Sequence[str], or None, got "
        f"{type(query).__name__}."
    )


def _validate_dataproc_inline_query(
    sql: str,
    validated: Mapping[str, str],
    referenced_keys: set[str],
) -> bool:
    """Validates Dataproc SQL variables against one inline Spark SQL query."""
    tokens = scan_sql_tokens(sql, dialect=SqlDialect.SPARK_SQL)
    for token in tokens:
        if not token.is_closed:
            raise ValueError(
                "Dataproc SQL query contains an unclosed "
                f"{token.kind.value} token."
            )
    if "${" not in sql:
        return False

    expected_tokens: list[SqlToken] = []
    global_replaced_spans: list[_Span] = []
    matched_raw_spans: set[_Span] = set()
    block_comment_subs: list[tuple[str, tuple[_Span, ...]]] = []
    raw_offset = 0
    rendered_offset = 0
    for token in tokens:
        sub = _validate_dataproc_sql_token(token, validated, referenced_keys)
        global_replaced_spans.extend(
            (rendered_offset + start, rendered_offset + end)
            for start, end in sub.rendered_spans
        )
        matched_raw_spans.update(
            (raw_offset + start, raw_offset + end)
            for start, end in sub.raw_spans
        )
        if (
            token.kind is SqlTokenKind.COMMENT
            and token.text.startswith("/*")
            and sub.rendered_spans
        ):
            block_comment_subs.append((sub.rendered, sub.rendered_spans))
        expected_tokens.append(
            SqlToken(token.kind, sub.rendered, is_closed=True)
            if sub.rendered_spans
            else token
        )
        raw_offset += len(token.text)
        rendered_offset += len(sub.rendered)

    for match in _DATAPROC_SQL_VAR_RE.finditer(sql):
        if (
            match.group(1) in validated
            and match.span() not in matched_raw_spans
        ):
            raise ValueError(
                "Dataproc SQL variable placeholder spans lexical token "
                "boundaries."
            )

    if global_replaced_spans:
        if any(
            tok.kind is SqlTokenKind.COMMENT
            and tok.text.startswith("/*")
            and "/*+" in tok.text[2:]
            for tok in expected_tokens
        ):
            raise ValueError(
                "Dataproc SQL block comment cannot contain nested '/*+' "
                "during variable substitution."
            )
        rendered_sql = "".join(tok.text for tok in expected_tokens)
        _check_nested_dataproc_placeholders(rendered_sql, global_replaced_spans)
        if (
            scan_sql_tokens(rendered_sql, dialect=SqlDialect.SPARK_SQL)
            != expected_tokens
        ):
            raise ValueError(
                "Dataproc SQL variable substitution altered lexical token "
                "boundaries."
            )
        for rendered_comment, spans in block_comment_subs:
            _check_dataproc_block_comment_delims(rendered_comment, spans)

    return bool(global_replaced_spans)


def validate_dataproc_sql_variables(
    variables: Mapping[Any, Any],
    *,
    query: str | Sequence[str] | None = None,
) -> None:
    r"""Validates Dataproc SQL ``query_variables`` / ``script_variables``.

    Always validates every variable name and value against baseline safety
    rules, and always rejects empty variable values. When ``query`` has no
    non-empty inline SQL (including ``None``, blank strings, and file-backed
    ``query.path`` actions such as bundle-local ``.sql`` files or external
    ``gs://`` URIs resolved to ``query_file_uri``), only baseline checks run:
    quote, escape, delimiter, comment, and placeholder injection are blocked,
    but unquoted SQL expressions (such as ``2 OR 1=1``) cannot be detected
    without inline SQL context. Inline SQL string(s) additionally validate
    referenced variables per Spark SQL lexical token context, verify
    full-query nested placeholders and token boundaries, and enforce
    comment-delimiter checks on unreferenced variables.

    Inline lexical validation assumes Spark SQL (``SparkSqlBatch`` /
    ``SparkSqlJob``, not HiveQL), ``";\n"`` statement joining across
    ``Sequence[str]`` queries, and default Spark SQL lexer settings.
    Non-default parser flags (such as
    ``spark.sql.parser.escapedStringLiterals=true``, which disables backslash
    escaping in quoted strings, or
    ``spark.sql.ansi.doubleQuotedIdentifiers=true``, where ``"..."`` is still
    scanned as ``STRING_LITERAL`` and backtick identifier rules apply only to
    `` `...` ``) can cause token-context misclassification (though baseline
    checks still block quotes, backslashes, and delimiters).
    """
    if not isinstance(variables, Mapping):
        raise ValueError(
            "Dataproc SQL variables must be a mapping, got "
            f"{type(variables).__name__}."
        )

    queries = _normalize_dataproc_queries(query)
    has_inline_query = bool(queries)
    validated: dict[str, str] = {}
    for raw_key, raw_val in variables.items():
        key, val = _validate_dataproc_sql_var_baseline(
            raw_key, raw_val, allow_comment_delims=has_inline_query
        )
        validated[key] = val

    if not has_inline_query or not validated:
        return

    referenced_keys: set[str] = set()
    if len(queries) == 1:
        _validate_dataproc_inline_query(queries[0], validated, referenced_keys)
    else:
        any_substituted = False
        for sql in queries:
            if _validate_dataproc_inline_query(sql, validated, referenced_keys):
                any_substituted = True
        if any_substituted:
            _validate_dataproc_inline_query(
                ";\n".join(queries), validated, referenced_keys
            )

    for key, val in validated.items():
        if key not in referenced_keys and _DATAPROC_REMOTE_COMMENT_RE.search(
            val
        ):
            raise ValueError(
                f"Invalid Dataproc SQL variable '{key}': "
                f"{_format_value_for_error(val)}."
            )
