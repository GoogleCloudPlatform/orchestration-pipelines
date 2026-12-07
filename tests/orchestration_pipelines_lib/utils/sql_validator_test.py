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
"""Unit tests for the lexical SQL tokenizer and BigQuery SQL validator."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import pytest

from orchestration_pipelines_lib.utils import sql_validator
from orchestration_pipelines_lib.utils.sql_validator import (
    SqlDialect,
    SqlToken,
    SqlTokenKind,
    scan_sql_tokens,
)


def _make_bq_config(query: str, params: Mapping[str, Any]) -> dict[str, Any]:
    """Builds a BigQuery job configuration dict with query parameters."""
    return {
        "query": {
            "query": query,
            "queryParameters": [
                {"name": k, "parameterValue": {"value": v}}
                for k, v in params.items()
            ],
        }
    }


@pytest.mark.parametrize(
    ("query", "expected_kinds"),
    [
        ("", []),
        ("SELECT 1 - 2 / 3", [SqlTokenKind.CODE]),
        ("- 1 -- c", [SqlTokenKind.CODE, SqlTokenKind.COMMENT]),
        (
            "SELECT `${t}` FROM t WHERE a = '${s}' -- ${c}\n",
            [
                SqlTokenKind.CODE,
                SqlTokenKind.BACKTICK_IDENT,
                SqlTokenKind.CODE,
                SqlTokenKind.STRING_LITERAL,
                SqlTokenKind.CODE,
                SqlTokenKind.COMMENT,
            ],
        ),
        (
            "# hash comment\nSELECT 1 /* block */ + 2",
            [
                SqlTokenKind.COMMENT,
                SqlTokenKind.CODE,
                SqlTokenKind.COMMENT,
                SqlTokenKind.CODE,
            ],
        ),
        ("/* unclosed comment ${x}", [SqlTokenKind.COMMENT]),
        ("/*/", [SqlTokenKind.COMMENT]),
        ("-- line comment without newline", [SqlTokenKind.COMMENT]),
        (
            "SELECT 'esc\\'d', \"esc\\\"d\"",
            [
                SqlTokenKind.CODE,
                SqlTokenKind.STRING_LITERAL,
                SqlTokenKind.CODE,
                SqlTokenKind.STRING_LITERAL,
            ],
        ),
        (
            "SELECT '''multi\\'\nline''', \"\"\"double\"\"\"",
            [
                SqlTokenKind.CODE,
                SqlTokenKind.STRING_LITERAL,
                SqlTokenKind.CODE,
                SqlTokenKind.STRING_LITERAL,
            ],
        ),
        (
            "SELECT '''unclosed triple\\",
            [SqlTokenKind.CODE, SqlTokenKind.STRING_LITERAL],
        ),
        (
            "SELECT * FROM `my-proj.my_ds.${tbl}``o`",
            [
                SqlTokenKind.CODE,
                SqlTokenKind.BACKTICK_IDENT,
                SqlTokenKind.BACKTICK_IDENT,
            ],
        ),
        (
            r"SELECT `a\```b` FROM t",
            [
                SqlTokenKind.CODE,
                SqlTokenKind.BACKTICK_IDENT,
                SqlTokenKind.BACKTICK_IDENT,
                SqlTokenKind.CODE,
            ],
        ),
        (
            "SELECT 'a\\''' WHERE id = 1",
            [
                SqlTokenKind.CODE,
                SqlTokenKind.STRING_LITERAL,
                SqlTokenKind.STRING_LITERAL,
            ],
        ),
        (
            "SELECT `${unclosed}",
            [
                SqlTokenKind.CODE,
                SqlTokenKind.BACKTICK_IDENT,
            ],
        ),
        (
            "-- hdr\rSELECT 1",
            [SqlTokenKind.COMMENT, SqlTokenKind.CODE],
        ),
        (
            "# hdr\rSELECT 1",
            [SqlTokenKind.COMMENT, SqlTokenKind.CODE],
        ),
        (
            "-- hdr\r\nSELECT 1",
            [SqlTokenKind.COMMENT, SqlTokenKind.CODE],
        ),
    ],
)
def test_scan_sql_tokens_round_trip_and_kinds(
    query: str,
    expected_kinds: list[SqlTokenKind],
) -> None:
    """Preserves round-trip text and classifies default GoogleSQL token kinds."""
    tokens = scan_sql_tokens(query)

    assert "".join(tok.text for tok in tokens) == query
    assert [tok.kind for tok in tokens] == expected_kinds


@pytest.mark.parametrize(
    ("query", "expected_closed"),
    [
        ("'closed'", [True]),
        ("'unclosed", [False]),
        (r"r'a\'", [True, False]),
        ("'''triple'''", [True]),
        ("'''unclosed", [False]),
        ("`tbl`", [True]),
        (r"`tbl\`", [False]),
        ("`unclosed", [False]),
        ("/* block */", [True]),
        ("/*/", [False]),
        ("/* unclosed", [False]),
        ("-- eof", [True]),
        ("# eof", [True]),
        ("SELECT 'a\\''' WHERE id = 1", [True, True, False]),
        ("SELECT * FROM `my-proj.my_ds.${tbl}``o`", [True, True, True]),
        (r"SELECT `a\```b` FROM t", [True, True, True, True]),
    ],
)
def test_scan_sql_tokens_reports_closure(
    query: str,
    expected_closed: list[bool],
) -> None:
    """Marks unclosed quoted tokens and block comments with is_closed=False."""
    tokens = scan_sql_tokens(query)

    assert [tok.is_closed for tok in tokens] == expected_closed


@pytest.mark.parametrize(
    ("query", "expected_tokens"),
    [
        (
            "SELECT 'it''s ${x}'",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, "'it''s ${x}'"),
            ],
        ),
        (
            'SELECT "a""b"',
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, '"a""b"'),
            ],
        ),
        (
            "SELECT `a``b`",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.BACKTICK_IDENT, "`a``b`"),
            ],
        ),
        (
            "SELECT REPLACE(name, '''', '')",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT REPLACE(name, "),
                SqlToken(SqlTokenKind.STRING_LITERAL, "''''"),
                SqlToken(SqlTokenKind.CODE, ", "),
                SqlToken(SqlTokenKind.STRING_LITERAL, "''"),
                SqlToken(SqlTokenKind.CODE, ")"),
            ],
        ),
        (
            "SELECT '''a'",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, "'''a'"),
            ],
        ),
        (
            'SELECT """a"',
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, '"""a"'),
            ],
        ),
        (
            (
                "SELECT REPLACE(a, '''', '') WHERE id = ${id} "
                "AND x = REPLACE(b, '''', '')"
            ),
            [
                SqlToken(SqlTokenKind.CODE, "SELECT REPLACE(a, "),
                SqlToken(SqlTokenKind.STRING_LITERAL, "''''"),
                SqlToken(SqlTokenKind.CODE, ", "),
                SqlToken(SqlTokenKind.STRING_LITERAL, "''"),
                SqlToken(
                    SqlTokenKind.CODE,
                    ") WHERE id = ${id} AND x = REPLACE(b, ",
                ),
                SqlToken(SqlTokenKind.STRING_LITERAL, "''''"),
                SqlToken(SqlTokenKind.CODE, ", "),
                SqlToken(SqlTokenKind.STRING_LITERAL, "''"),
                SqlToken(SqlTokenKind.CODE, ")"),
            ],
        ),
        (
            r"SELECT `col\`, ${id} FROM `t`",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.BACKTICK_IDENT, r"`col\`"),
                SqlToken(SqlTokenKind.CODE, ", ${id} FROM "),
                SqlToken(SqlTokenKind.BACKTICK_IDENT, "`t`"),
            ],
        ),
        (
            r"SELECT r'foo\' WHERE id = ${id}",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, r"r'foo\'"),
                SqlToken(SqlTokenKind.CODE, " WHERE id = ${id}"),
            ],
        ),
        (
            r'SELECT R"foo\" WHERE id = ${id} -- "',
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, r'R"foo\"'),
                SqlToken(SqlTokenKind.CODE, " WHERE id = ${id} "),
                SqlToken(SqlTokenKind.COMMENT, '-- "'),
            ],
        ),
        (
            "SELECT bar'x'",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT bar"),
                SqlToken(SqlTokenKind.STRING_LITERAL, "'x'"),
            ],
        ),
        (
            "# SELECT ${id}",
            [SqlToken(SqlTokenKind.CODE, "# SELECT ${id}")],
        ),
        (
            "/* outer /* inner */ still comment */ SELECT 1",
            [
                SqlToken(
                    SqlTokenKind.COMMENT,
                    "/* outer /* inner */ still comment */",
                ),
                SqlToken(SqlTokenKind.CODE, " SELECT 1"),
            ],
        ),
        (
            "SELECT $$'$$ WHERE id = ${id} -- '",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, "$$'$$"),
                SqlToken(SqlTokenKind.CODE, " WHERE id = ${id} "),
                SqlToken(SqlTokenKind.COMMENT, "-- '"),
            ],
        ),
        (
            "SELECT $tag$it's $$nested$$$tag$ WHERE id = ${id}",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(
                    SqlTokenKind.STRING_LITERAL,
                    "$tag$it's $$nested$$$tag$",
                ),
                SqlToken(SqlTokenKind.CODE, " WHERE id = ${id}"),
            ],
        ),
        (
            "SELECT $Tag$still $tag$ open$Tag$ WHERE id = ${id}",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(
                    SqlTokenKind.STRING_LITERAL,
                    "$Tag$still $tag$ open$Tag$",
                ),
                SqlToken(SqlTokenKind.CODE, " WHERE id = ${id}"),
            ],
        ),
        (
            "SELECT $$$$ WHERE id = ${id}",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, "$$$$"),
                SqlToken(SqlTokenKind.CODE, " WHERE id = ${id}"),
            ],
        ),
        (
            "SELECT a$$'$$",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT a"),
                SqlToken(SqlTokenKind.STRING_LITERAL, "$$'$$"),
            ],
        ),
        (
            "-- note \\\n'\nSELECT * FROM t WHERE id = ${id} -- '",
            [
                SqlToken(SqlTokenKind.COMMENT, "-- note \\\n'\n"),
                SqlToken(
                    SqlTokenKind.CODE,
                    "SELECT * FROM t WHERE id = ${id} ",
                ),
                SqlToken(SqlTokenKind.COMMENT, "-- '"),
            ],
        ),
        (
            "-- note \\\\\n'\nSELECT 1",
            [
                SqlToken(SqlTokenKind.COMMENT, "-- note \\\\\n'\n"),
                SqlToken(SqlTokenKind.CODE, "SELECT 1"),
            ],
        ),
        (
            "-- note \\\r\nSELECT 1",
            [
                SqlToken(SqlTokenKind.COMMENT, "-- note \\\r\n"),
                SqlToken(SqlTokenKind.CODE, "SELECT 1"),
            ],
        ),
        (
            "-- note \\\rSELECT 1",
            [
                SqlToken(SqlTokenKind.COMMENT, "-- note \\\r"),
                SqlToken(SqlTokenKind.CODE, "SELECT 1"),
            ],
        ),
        (
            "SELECT /*+ H('*/') */ * FROM t WHERE id = ${id} -- '",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT /*+ H("),
                SqlToken(SqlTokenKind.STRING_LITERAL, "'*/'"),
                SqlToken(
                    SqlTokenKind.CODE,
                    ") */ * FROM t WHERE id = ${id} ",
                ),
                SqlToken(SqlTokenKind.COMMENT, "-- '"),
            ],
        ),
        (
            "/*+ BROADCAST(${t}) */ SELECT 1",
            [SqlToken(SqlTokenKind.CODE, "/*+ BROADCAST(${t}) */ SELECT 1")],
        ),
        (
            "/*+/* comment */ SELECT 1",
            [
                SqlToken(SqlTokenKind.CODE, "/*+"),
                SqlToken(SqlTokenKind.COMMENT, "/* comment */"),
                SqlToken(SqlTokenKind.CODE, " SELECT 1"),
            ],
        ),
        (
            "SELECT /* /*+ */ 1 FROM t WHERE id = ${id} -- */",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.COMMENT, "/* /*+ */"),
                SqlToken(
                    SqlTokenKind.CODE,
                    " 1 FROM t WHERE id = ${id} ",
                ),
                SqlToken(SqlTokenKind.COMMENT, "-- */"),
            ],
        ),
        (
            "/* /*+ /* inner */ */ SELECT 1",
            [
                SqlToken(SqlTokenKind.COMMENT, "/* /*+ /* inner */ */"),
                SqlToken(SqlTokenKind.CODE, " SELECT 1"),
            ],
        ),
        (
            "/* /*+*/ SELECT 1",
            [
                SqlToken(SqlTokenKind.COMMENT, "/* /*+*/"),
                SqlToken(SqlTokenKind.CODE, " SELECT 1"),
            ],
        ),
        (
            "/**/",
            [SqlToken(SqlTokenKind.COMMENT, "/**/")],
        ),
        (
            "/* /* */* */",
            [SqlToken(SqlTokenKind.COMMENT, "/* /* */* */")],
        ),
        (
            "/* /* */*/* */",
            [
                SqlToken(SqlTokenKind.COMMENT, "/* /* */*/"),
                SqlToken(SqlTokenKind.CODE, "* */"),
            ],
        ),
        (
            "REFRESH TABLE t",
            [SqlToken(SqlTokenKind.CODE, "REFRESH TABLE t")],
        ),
        (
            r"r'foo\'",
            [SqlToken(SqlTokenKind.STRING_LITERAL, r"r'foo\'")],
        ),
        (
            "SELECT r'a''b'",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, "r'a'"),
                SqlToken(SqlTokenKind.STRING_LITERAL, "'b'"),
            ],
        ),
        (
            "SELECT r''",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, "r''"),
            ],
        ),
        (
            r"SELECT 'a\''",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, r"'a\''"),
            ],
        ),
        (
            r"SELECT 1r'a\''",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT 1r"),
                SqlToken(SqlTokenKind.STRING_LITERAL, r"'a\''"),
            ],
        ),
        (
            r"SELECT _r'a\''",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT _r"),
                SqlToken(SqlTokenKind.STRING_LITERAL, r"'a\''"),
            ],
        ),
        (
            r"SELECT (r'a\')",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT ("),
                SqlToken(SqlTokenKind.STRING_LITERAL, r"r'a\'"),
                SqlToken(SqlTokenKind.CODE, ")"),
            ],
        ),
        (
            r"SELECT a+r'foo\'",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT a+"),
                SqlToken(SqlTokenKind.STRING_LITERAL, r"r'foo\'"),
            ],
        ),
        (
            "SELECT $tag_1$'x'$tag_1$",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT $tag_1$"),
                SqlToken(SqlTokenKind.STRING_LITERAL, "'x'"),
                SqlToken(SqlTokenKind.CODE, "$tag_1$"),
            ],
        ),
        (
            "SELECT $1$'x'$1$",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT $1$"),
                SqlToken(SqlTokenKind.STRING_LITERAL, "'x'"),
                SqlToken(SqlTokenKind.CODE, "$1$"),
            ],
        ),
        (
            "SELECT $a$foo$b$a$ WHERE id = ${id}",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, "$a$foo$b$a$"),
                SqlToken(SqlTokenKind.CODE, " WHERE id = ${id}"),
            ],
        ),
        (
            r"SELECT 'a\\' WHERE id = ${id}",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, r"'a\\'"),
                SqlToken(SqlTokenKind.CODE, " WHERE id = ${id}"),
            ],
        ),
        (
            r"SELECT 'a\\'' WHERE id = ${id} -- '",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(
                    SqlTokenKind.STRING_LITERAL,
                    r"'a\\'' WHERE id = ${id} -- '",
                ),
            ],
        ),
        (
            r'SELECT "a\""',
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, r'"a\""'),
            ],
        ),
        (
            r'SELECT "a\"\"b"',
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, r'"a\"\"b"'),
            ],
        ),
    ],
)
def test_scan_sql_tokens_spark_sql_syntax(
    query: str,
    expected_tokens: list[SqlToken],
) -> None:
    """Scans Spark SQL doubled quotes, raw/dollar strings, comments, and hints."""
    tokens = scan_sql_tokens(query, dialect=SqlDialect.SPARK_SQL)

    assert "".join(tok.text for tok in tokens) == query
    assert tokens == expected_tokens
    assert all(tok.is_closed for tok in tokens)


@pytest.mark.parametrize(
    ("query", "expected_tokens"),
    [
        (
            r'SELECT R"foo\" WHERE id = ${id}"',
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, r'R"foo\"'),
                SqlToken(SqlTokenKind.CODE, " WHERE id = ${id}"),
                SqlToken(SqlTokenKind.STRING_LITERAL, '"', is_closed=False),
            ],
        ),
        (
            "/* outer /* inner */",
            [
                SqlToken(
                    SqlTokenKind.COMMENT,
                    "/* outer /* inner */",
                    is_closed=False,
                ),
            ],
        ),
        (
            "/* /*+/*/ SELECT 1",
            [
                SqlToken(
                    SqlTokenKind.COMMENT,
                    "/* /*+/*/ SELECT 1",
                    is_closed=False,
                ),
            ],
        ),
        (
            "/*/",
            [
                SqlToken(
                    SqlTokenKind.COMMENT,
                    "/*/",
                    is_closed=False,
                ),
            ],
        ),
        (
            "/*/*/",
            [
                SqlToken(
                    SqlTokenKind.COMMENT,
                    "/*/*/",
                    is_closed=False,
                ),
            ],
        ),
        (
            "/*/*/*/",
            [
                SqlToken(
                    SqlTokenKind.COMMENT,
                    "/*/*/*/",
                    is_closed=False,
                ),
            ],
        ),
        (
            "SELECT `col``",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(
                    SqlTokenKind.BACKTICK_IDENT,
                    "`col``",
                    is_closed=False,
                ),
            ],
        ),
        (
            r"SELECT 'a\'''",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(
                    SqlTokenKind.STRING_LITERAL,
                    r"'a\'''",
                    is_closed=False,
                ),
            ],
        ),
        (
            "SELECT $$unclosed '",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(
                    SqlTokenKind.STRING_LITERAL,
                    "$$unclosed '",
                    is_closed=False,
                ),
            ],
        ),
        (
            "SELECT $$$",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(
                    SqlTokenKind.STRING_LITERAL,
                    "$$$",
                    is_closed=False,
                ),
            ],
        ),
        (
            "SELECT $tag$unclosed $other$",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(
                    SqlTokenKind.STRING_LITERAL,
                    "$tag$unclosed $other$",
                    is_closed=False,
                ),
            ],
        ),
        (
            r"SELECT r'unclosed",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(
                    SqlTokenKind.STRING_LITERAL,
                    "r'unclosed",
                    is_closed=False,
                ),
            ],
        ),
        (
            r'SELECT R"unclosed',
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(
                    SqlTokenKind.STRING_LITERAL,
                    'R"unclosed',
                    is_closed=False,
                ),
            ],
        ),
    ],
)
def test_scan_sql_tokens_spark_sql_unclosed_boundaries(
    query: str,
    expected_tokens: list[SqlToken],
) -> None:
    """Tracks unclosed Spark SQL quotes, raw/dollar strings, and nested comments."""
    tokens = scan_sql_tokens(query, dialect=SqlDialect.SPARK_SQL)

    assert "".join(tok.text for tok in tokens) == query
    assert tokens == expected_tokens


def test_scan_sql_tokens_rejects_invalid_dialect() -> None:
    """Rejects unknown SQL dialect values."""
    invalid_dialect: Any = "invalid"

    with pytest.raises(ValueError):
        scan_sql_tokens("SELECT 1", dialect=invalid_dialect)


@pytest.mark.parametrize(
    ("query", "expected_googlesql_tokens", "expected_spark_tokens"),
    [
        (
            "SELECT '''a'${id}'''",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, "'''a'${id}'''"),
            ],
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, "'''a'"),
                SqlToken(SqlTokenKind.CODE, "${id}"),
                SqlToken(SqlTokenKind.STRING_LITERAL, "'''", is_closed=False),
            ],
        ),
        (
            "SELECT $$'$$",
            [
                SqlToken(SqlTokenKind.CODE, "SELECT $$"),
                SqlToken(
                    SqlTokenKind.STRING_LITERAL,
                    "'$$",
                    is_closed=False,
                ),
            ],
            [
                SqlToken(SqlTokenKind.CODE, "SELECT "),
                SqlToken(SqlTokenKind.STRING_LITERAL, "$$'$$"),
            ],
        ),
        (
            "-- note \\\nSELECT 1",
            [
                SqlToken(SqlTokenKind.COMMENT, "-- note \\\n"),
                SqlToken(SqlTokenKind.CODE, "SELECT 1"),
            ],
            [
                SqlToken(SqlTokenKind.COMMENT, "-- note \\\nSELECT 1"),
            ],
        ),
        (
            "/*+ BROADCAST(t) */ SELECT 1",
            [
                SqlToken(SqlTokenKind.COMMENT, "/*+ BROADCAST(t) */"),
                SqlToken(SqlTokenKind.CODE, " SELECT 1"),
            ],
            [
                SqlToken(
                    SqlTokenKind.CODE,
                    "/*+ BROADCAST(t) */ SELECT 1",
                ),
            ],
        ),
    ],
)
def test_scan_sql_tokens_dialect_differences(
    query: str,
    expected_googlesql_tokens: list[SqlToken],
    expected_spark_tokens: list[SqlToken],
) -> None:
    """Verifies dialect differences between GoogleSQL and Spark SQL."""
    googlesql_tokens = scan_sql_tokens(query, dialect=SqlDialect.GOOGLE_SQL)
    spark_tokens = scan_sql_tokens(query, dialect=SqlDialect.SPARK_SQL)

    assert googlesql_tokens == expected_googlesql_tokens
    assert spark_tokens == expected_spark_tokens


@pytest.mark.parametrize(
    ("query", "params"),
    [
        (
            "-- Keep ${evil} untouched\nSELECT 1",
            {"evil": "'; DROP TABLE users; --"},
        ),
        (
            "# Keep ${evil} untouched\nSELECT 1",
            {"evil": "1 OR 1=1"},
        ),
        (
            "/* ${evil} */ SELECT 1",
            {"evil": "*/ DROP TABLE users; /*"},
        ),
        (
            "-- don't ${evil}\nSELECT 1",
            {"evil": "'; DROP TABLE users; --"},
        ),
    ],
)
def test_interpolate_bq_query_params_preserves_comments(
    query: str,
    params: dict[str, Any],
) -> None:
    """Leaves ``${param}`` placeholders inside SQL comments untouched."""
    cfg = _make_bq_config(query, params)

    updated = sql_validator.interpolate_bq_query_params(cfg)

    assert updated is cfg
    assert updated["query"]["query"] == query


@pytest.mark.parametrize(
    ("query", "params", "expected_query"),
    [
        (
            "SELECT * FROM `${tbl}`",
            {"tbl": "s3ns:my-proj.my_ds.orders"},
            "SELECT * FROM `s3ns:my-proj.my_ds.orders`",
        ),
        (
            "SELECT * FROM `${tbl}`",
            {"tbl": "google.com:my-proj:my_ds.orders"},
            "SELECT * FROM `google.com:my-proj:my_ds.orders`",
        ),
        (
            "SELECT * FROM `${tbl}`",
            {"tbl": "étudiant 01-test"},
            "SELECT * FROM `étudiant 01-test`",
        ),
        (
            "SELECT * FROM `${tbl}`",
            {"tbl": "orders$20261203"},
            "SELECT * FROM `orders$20261203`",
        ),
        (
            "SELECT * FROM `${tbl}`",
            {"tbl": "orders$__NULL__"},
            "SELECT * FROM `orders$__NULL__`",
        ),
        (
            "SELECT * FROM `${tbl}`",
            {"tbl": "orders$__UNPARTITIONED__"},
            "SELECT * FROM `orders$__UNPARTITIONED__`",
        ),
        (
            "SELECT * FROM `${tbl}`",
            {"tbl": "orders$-100"},
            "SELECT * FROM `orders$-100`",
        ),
        (
            "SELECT * FROM `orders${suffix}`",
            {"suffix": ""},
            "SELECT * FROM `orders`",
        ),
        (
            "SELECT * FROM `my-proj.my_ds.${tbl}``o`",
            {"tbl": "orders"},
            "SELECT * FROM `my-proj.my_ds.orders``o`",
        ),
        (
            "SELECT * FROM `my-proj.${ds}.${other}`",
            {"ds": "raw_ds"},
            "SELECT * FROM `my-proj.raw_ds.${other}`",
        ),
        (
            "SELECT * FROM `${tbl}`",
            {"tbl": "é" * 512},
            f"SELECT * FROM `{'é' * 512}`",
        ),
        (
            "SELECT * FROM `my#proj`.`${tbl}`",
            {"tbl": "orders"},
            "SELECT * FROM `my#proj`.`orders`",
        ),
        (
            "SELECT '${v}'",
            {"v": "Dummy Name 2"},
            "SELECT 'Dummy Name 2'",
        ),
        (
            "SELECT '${v}'",
            {"v": "a--b"},
            "SELECT 'a--b'",
        ),
        (
            'SELECT "${v}"',
            {"v": "#ticket 123 (ok)"},
            'SELECT "#ticket 123 (ok)"',
        ),
        (
            "EXPORT DATA OPTIONS(uri='${v}', format='PARQUET') AS SELECT 1",
            {"v": "gs://my-bucket/exports/2026-12-07/*.parquet"},
            (
                "EXPORT DATA OPTIONS("
                "uri='gs://my-bucket/exports/2026-12-07/*.parquet', "
                "format='PARQUET') AS SELECT 1"
            ),
        ),
        (
            "LOAD DATA OVERWRITE t FROM FILES(format='CSV', uris=['${v}'])",
            {"v": "gs://my-bucket/*/part.csv"},
            (
                "LOAD DATA OVERWRITE t FROM FILES(format='CSV', "
                "uris=['gs://my-bucket/*/part.csv'])"
            ),
        ),
        (
            "SELECT '''it's ${v}'''",
            {"v": "safe_value"},
            "SELECT '''it's safe_value'''",
        ),
        (
            'SELECT """he said "hi" ${v}"""',
            {"v": "safe_value"},
            'SELECT """he said "hi" safe_value"""',
        ),
        (
            "SELECT r'${v}' WHERE n = ${n}",
            {"v": "raw value", "n": "42"},
            "SELECT r'raw value' WHERE n = 42",
        ),
        (
            r"SELECT r'abc\\' WHERE n = ${n}",
            {"n": "-3.14"},
            r"SELECT r'abc\\' WHERE n = -3.14",
        ),
        (
            r"SELECT r'a\'b' WHERE n = ${n}",
            {"n": "1.5e-3"},
            r"SELECT r'a\'b' WHERE n = 1.5e-3",
        ),
        (
            "SELECT * FROM ${tbl} LIMIT ${lim}",
            {"tbl": "my_ds.my_tbl", "lim": "2E+3"},
            "SELECT * FROM my_ds.my_tbl LIMIT 2E+3",
        ),
        (
            "SELECT '${a}', @uval FROM `p.d.t`",
            {"a": "${b}", "b": "nope", "uval": "'; DROP TABLE users; --"},
            "SELECT '${b}', @uval FROM `p.d.t`",
        ),
        (
            r"SELECT r'dir\\${sub}'",
            {"sub": ""},
            r"SELECT r'dir\\'",
        ),
        (
            "-- hdr\rSELECT * FROM `${tbl}`",
            {"tbl": "orders"},
            "-- hdr\rSELECT * FROM `orders`",
        ),
    ],
)
def test_interpolate_bq_query_params_allows_valid_context_values(
    query: str,
    params: dict[str, Any],
    expected_query: str,
) -> None:
    """Allows safe context-appropriate ``${param}`` substitutions."""
    cfg = _make_bq_config(query, params)

    updated = sql_validator.interpolate_bq_query_params(cfg)

    assert updated["query"]["query"] == expected_query


@pytest.mark.parametrize(
    ("query", "value"),
    [
        ("SELECT * FROM `${v}`", "orders`; DROP TABLE x"),
        ("SELECT * FROM `${v}`", "orders\\x"),
        ("SELECT * FROM `${v}`", "orders;DROP"),
        ("SELECT * FROM `${v}`", "orders'x"),
        ("SELECT * FROM `${v}`", 'orders"x'),
        ("SELECT * FROM `${v}`", "orders=1"),
        ("SELECT * FROM `${v}`", "orders(1)"),
        ("SELECT * FROM `${v}`", "orders*"),
        ("SELECT * FROM `${v}`", "${nested}"),
        ("SELECT * FROM `${v}`", ""),
        ("SELECT * FROM `${v}`", "   "),
        ("SELECT * FROM `${v}`", "orders\n"),
        ("SELECT * FROM `${v}`", "é" * 513),
        ("SELECT * FROM `${v}`", "orders$bad"),
        ("SELECT * FROM `${v}`", "orders$1$2"),
        ("SELECT * FROM `${v}`", "orders$"),
        ("SELECT * FROM `${v}`", "$20261203"),
        ("SELECT * FROM `my-proj.my_ds.${v}`", "$20261203"),
        ("SELECT * FROM `${v}`", ":"),
        ("SELECT * FROM `${v}`", ":::"),
        ("SELECT * FROM `${v}`", "orders:"),
        ("SELECT * FROM `${v}`", ":orders"),
        ("SELECT * FROM `${v}`", "my-proj:.orders"),
        ("SELECT * FROM `my-proj.${v}.orders`", ""),
        ("SELECT * FROM `my-proj.${v}.orders`", "   "),
        ("SELECT * FROM `my-proj.my_ds.${v}`", "orders."),
        ("SELECT * FROM `my-proj.my_ds.${v}`", "."),
        ("SELECT * FROM `my-proj.my_ds.${v}``o`", ""),
        ("SELECT `${v}``alias` FROM t", ""),
        ("SELECT '${v}'", "'; DROP TABLE x; --"),
        ("SELECT '${v}'", 'a"b'),
        ("SELECT '${v}'", "a`b"),
        ("SELECT '${v}'", "a\\b"),
        ("SELECT '${v}'", "a;b"),
        ("SELECT '${v}'", "a|b"),
        ("SELECT '${v}'", "a&b"),
        ("SELECT '${v}'", "a\nb"),
        ("SELECT '${v}'", "a\rb"),
        ("SELECT '${v}'", "a\x00b"),
        ("SELECT '${v}'", "a\x85b"),
        ("SELECT '${v}'", "a\u2028b"),
        ("SELECT '${v}'", "a\u2029b"),
        ('SELECT "${v}"', 'a"; DROP TABLE x'),
        ("SELECT '''${v}'''", "a'; DROP TABLE x"),
        ("SELECT 1 FROM t WHERE 'x--y' = '${v}'", "'; DROP TABLE x"),
        ("SELECT r'${v}'", "a\\b"),
        ("SELECT * FROM t WHERE id = ${v}", "1 OR 1=1"),
        ("SELECT * FROM t WHERE id = ${v}", "UNION SELECT 1"),
        ("SELECT * FROM t WHERE id = ${v}", "1; DROP TABLE x"),
        ("SELECT * FROM t WHERE id = ${v}", "1--comment"),
        ("SELECT * FROM t WHERE id = ${v}", "1/*c*/"),
        ("SELECT * FROM t WHERE id = ${v}", "(1)"),
        ("SELECT * FROM t WHERE col = ${v}", "bad-ident"),
        ("SELECT * FROM t WHERE col = ${v}", "20261207_v1"),
        ("SELECT * FROM t WHERE col = ${v}", "a.b.c.d.e"),
        ("SELECT * FROM t WHERE col = ${v}", ""),
        ("SELECT * FROM t WHERE col = ${v}", "a" * 1025),
        (r"SELECT r'^\${v}'", ""),
        (r"SELECT r'''^\${v}'''", ""),
        ("SELECT '''a'${v}'''", ""),
        (r"SELECT * FROM `tbl\${v}`", ""),
        ("SELECT '${v}", "safe"),
        ("SELECT * FROM `${v}", "orders"),
        (
            "SELECT * FROM orders WHERE total = 100 -${v} AND tenant_id = 42",
            "-1",
        ),
        ("SELECT -${v}", "-1"),
        ("-- hdr\rSELECT '''hello\n''' WHERE id = ${v} -- '''", "1 OR 1=1"),
        ("# hdr\rSELECT '''hello\n''' WHERE id = ${v} -- '''", "1 OR 1=1"),
    ],
)
def test_interpolate_bq_query_params_rejects_malicious_context_values(
    query: str,
    value: str,
) -> None:
    """Rejects unsafe ``${param}`` values per lexical SQL token context."""
    cfg = _make_bq_config(query, {"v": value})

    with pytest.raises(ValueError):
        sql_validator.interpolate_bq_query_params(cfg)


def test_interpolate_bq_query_params_rejects_multi_param_raw_string_breakout() -> (
    None
):
    """Rejects odd trailing backslash in raw string before later placeholders."""
    cfg = _make_bq_config(
        "SELECT * FROM users WHERE regex = r'^\\${pattern}' "
        "AND role = '${role}' AND active = TRUE",
        {"pattern": "", "role": " OR 1=1 #"},
    )

    with pytest.raises(ValueError, match="altered lexical token boundaries"):
        sql_validator.interpolate_bq_query_params(cfg)


def test_interpolate_bq_query_params_rejects_multi_param_double_partition_decorator() -> (
    None
):
    """Rejects double ``$`` partition decorators across adjacent placeholders."""
    cfg = _make_bq_config(
        "SELECT * FROM `${a}${b}`",
        {"a": "orders$20260101", "b": "$20260102"},
    )

    with pytest.raises(ValueError):
        sql_validator.interpolate_bq_query_params(cfg)


@pytest.mark.parametrize(
    ("query", "value"),
    [
        ("SELECT * FROM t WHERE col = ${v}", "a" * 1025),
        ("SELECT '${v}'", "x" * 200 + "'"),
    ],
)
def test_interpolate_bq_query_params_truncates_long_error_values(
    query: str,
    value: str,
) -> None:
    """Omits or truncates oversized invalid values in validation errors."""
    cfg = _make_bq_config(query, {"v": value})

    with pytest.raises(ValueError) as exc_info:
        sql_validator.interpolate_bq_query_params(cfg)

    assert value not in str(exc_info.value)


def test_validate_bq_destination_table_dict_truncates_oversized_table_id() -> (
    None
):
    """Truncates oversized invalid tableId values in destinationTable errors."""
    oversized = "orders;" + "x" * 150
    dest = {
        "projectId": "my-proj",
        "datasetId": "my_ds",
        "tableId": oversized,
    }

    with pytest.raises(ValueError) as exc_info:
        sql_validator.validate_bq_destination_table_dict(dest)

    msg = str(exc_info.value)
    assert oversized not in msg
    assert "chars)" in msg


@pytest.mark.parametrize("bad_table_id", [None, 123])
def test_validate_bq_destination_table_dict_formats_non_str_values(
    bad_table_id: Any,
) -> None:
    """Formats non-string destinationTable part values via repr()."""
    dest = {
        "projectId": "my-proj",
        "datasetId": "my_ds",
        "tableId": bad_table_id,
    }

    with pytest.raises(ValueError) as exc_info:
        sql_validator.validate_bq_destination_table_dict(dest)

    assert repr(bad_table_id) in str(exc_info.value)
