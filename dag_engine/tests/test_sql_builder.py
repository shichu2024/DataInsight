"""SQL 组装（R9，design.md 第 6 节）。"""

import pytest

from dag_engine.clients.sql_builder import build_sql, filter_sql, quote, time_literal
from dag_engine.errors import DagError
from datetime import datetime

NOW = datetime(2026, 12, 8, 12, 0, 0)


def test_select_all_from_mapped_table():
    assert build_sql({"table": "tbl_sales"}, table_map={"tbl_sales": "fact_orders"}) == 'SELECT * FROM "fact_orders"'


def test_unmapped_table_is_used_as_is():
    assert build_sql({"table": "fact_orders"}) == 'SELECT * FROM "fact_orders"'


def test_columns_and_filter():
    params = {"table": "t", "columns": ["region", "amount"], "filter": {"conditions": [
        {"id": "c1", "name": "region", "operator": "eq", "values": ["east"]},
        {"id": "c2", "name": "amount", "operator": "gt", "values": [10]}]}}
    assert build_sql(params) == 'SELECT "region", "amount" FROM "t" WHERE ("region" = \'east\' AND "amount" > 10)'


def test_qualified_columns_follow_the_table_map():
    params = {"table": ["a", "b"], "columns": ["a.x", "b.y"], "joins": [{"on": [["a.id", "b.id"]]}],
              "timeRange": {"timestamp": "a.time_id", "start": "2026-12-01", "end": "2026-12-02"},
              "filter": {"conditions": [{"id": "c", "name": "b.flag", "operator": "eq", "values": [1]}]}}
    sql = build_sql(params, table_map={"a": "t0", "b": "t1"})
    assert sql == ('SELECT "t0"."x", "t1"."y" FROM "t0" INNER JOIN "t1" ON "t0"."id" = "t1"."id" '
                   'WHERE "t0"."time_id" BETWEEN \'2026-12-01\' AND \'2026-12-02\' AND "t1"."flag" = 1')


@pytest.mark.parametrize("expression, expected", [
    ("now", "'2026-12-08 12:00:00'"), ("now-7days", "'2026-12-01 12:00:00'"), ("now-2d", "'2026-12-06 12:00:00'"),
    ("NOW-3Hours", "'2026-12-08 09:00:00'"), ("now-1mo", "'2026-11-08 12:00:00'"), ("now-90m", "'2026-12-08 10:30:00'"),
    ("2026-12-01", "'2026-12-01'"), ("2026-12-01T08:30:00", "'2026-12-01 08:30:00'"),
])
def test_time_expressions(expression, expected):
    assert time_literal(expression, NOW) == expected


@pytest.mark.parametrize("expression", ["yesterday", "now-7", "now--1d", "2026/12/01", "2026-13-01", "now()", ""])
def test_bad_time_expression(expression):
    with pytest.raises(DagError) as info:
        time_literal(expression, NOW)
    assert info.value.code == "SQL_TIME"


def test_time_range_becomes_between():
    params = {"table": "t", "timeRange": {"timestamp": "time_id", "start": "2026-12-01", "end": "now-1d"}}
    assert build_sql(params, now=NOW) == 'SELECT * FROM "t" WHERE "time_id" BETWEEN \'2026-12-01\' AND \'2026-12-07 12:00:00\''


def test_reversed_time_range_is_swapped_with_a_warning():
    warnings = []
    params = {"table": "t", "timeRange": {"timestamp": "time_id", "start": "2026-12-05", "end": "2026-12-01"}}
    sql = build_sql(params, warnings=warnings)
    assert "BETWEEN '2026-12-01' AND '2026-12-05'" in sql
    assert len(warnings) == 1 and "对调" in warnings[0]


def test_empty_time_range_is_ignored():
    assert build_sql({"table": "t", "timeRange": None}) == 'SELECT * FROM "t"'


def test_granularity_is_validated_and_reported():
    warnings = []
    sql = build_sql({"table": "t", "dataGranularity": "15m"}, warnings=warnings)
    assert sql == 'SELECT * FROM "t"'
    assert len(warnings) == 1 and "15m" in warnings[0]
    with pytest.raises(DagError) as info:
        build_sql({"table": "t", "dataGranularity": "hourly"})
    assert info.value.code == "SQL_GRANULARITY"


def test_criteria_and_or_not():
    flt = {"conditions": [{"id": "a", "name": "x", "operator": "eq", "values": [1]},
                          {"id": "b", "name": "y", "operator": "gt", "values": [2]},
                          {"id": "c", "name": "z", "operator": "is_null"}],
           "criteria": "a and (b or not c)"}
    assert filter_sql(flt) == '("x" = 1 AND ("y" > 2 OR NOT ("z" IS NULL)))'


def test_criteria_naming_unknown_condition_is_rejected():
    with pytest.raises(DagError):
        filter_sql({"conditions": [{"id": "a", "name": "x", "operator": "eq", "values": [1]}], "criteria": "a and q"})


def test_no_conditions_gives_empty_filter():
    assert filter_sql({}) == ""
    assert filter_sql({"conditions": []}) == ""


@pytest.mark.parametrize("condition, expected", [
    ({"name": "x", "operator": "in", "values": ["a", "b"]}, "\"x\" IN ('a', 'b')"),
    ({"name": "x", "operator": "not_in", "values": [1, 2]}, "\"x\" NOT IN (1, 2)"),
    ({"name": "x", "operator": "between", "values": [1, "2"]}, "\"x\" BETWEEN 1 AND 2"),
    ({"name": "x", "operator": "is_null"}, "\"x\" IS NULL"),
    ({"name": "x", "operator": "not_null"}, "\"x\" IS NOT NULL"),
    ({"name": "x", "operator": "like", "values": ["e%"]}, "\"x\" LIKE 'e%'"),
    ({"name": "x", "operator": "not_like", "values": ["e%"]}, "\"x\" NOT LIKE 'e%'"),
    ({"name": "x", "operator": "ne", "values": ["it's"]}, "\"x\" <> 'it''s'"),
    ({"name": "x", "operator": "le", "values": ["3.5"]}, "\"x\" <= 3.5"),
    ({"name": "x", "operator": "ge", "values": [-2]}, "\"x\" >= -2"),
    ({"name": "x", "operator": "lt", "values": [0]}, "\"x\" < 0"),
])
def test_operators(condition, expected):
    assert filter_sql({"conditions": [dict(condition, id="c")]}) == expected


@pytest.mark.parametrize("condition, code", [
    ({"id": "c", "name": "x", "operator": "in", "values": []}, "SQL_VALUE"),
    ({"id": "c", "name": "x", "operator": "between", "values": [1]}, "SQL_VALUE"),
    ({"id": "c", "name": "x", "operator": "eq"}, "SQL_VALUE"),
    ({"id": "c", "name": "x", "operator": "matches", "values": [1]}, "SQL_OPERATOR"),
    ({"id": "c", "name": "x; DROP TABLE t", "operator": "eq", "values": [1]}, "SQL_IDENTIFIER"),
])
def test_bad_conditions(condition, code):
    with pytest.raises(DagError) as info:
        filter_sql({"conditions": [condition]})
    assert info.value.code == code


def test_values_that_cannot_be_quoted():
    with pytest.raises(DagError) as info:
        filter_sql({"conditions": [{"id": "c", "name": "x", "operator": "eq", "values": [True]}]})
    assert info.value.code == "SQL_VALUE"


def test_joins_must_match_the_number_of_tables():
    with pytest.raises(DagError) as info:
        build_sql({"table": ["a", "b", "c"], "joins": [{"on": [["a.id", "b.id"]]}]})
    assert info.value.code == "SQL_JOIN"


def test_join_types():
    params = {"table": ["a", "b", "c"], "joins": [{"on": [["a.id", "b.id"]], "type": "left"},
                                                   {"on": [["a.id", "c.id"], ["a.k", "c.k"]], "type": "right"}]}
    sql = build_sql(params)
    assert sql.startswith('SELECT * FROM "a" LEFT JOIN "b" ON "a"."id" = "b"."id" RIGHT JOIN "c" ON "a"."id" = "c"."id" AND "a"."k" = "c"."k"')


@pytest.mark.parametrize("name", ['a"b', "a b", "a;drop", "a.b.c", "", "..", "1abc", "a-b"])
def test_quote_rejects_anything_but_identifiers(name):
    with pytest.raises(DagError) as info:
        quote(name)
    assert info.value.code == "SQL_IDENTIFIER"


def test_quote_accepts_table_and_column():
    assert quote("t.col_1") == '"t"."col_1"'
    assert quote("_x9") == '"_x9"'
