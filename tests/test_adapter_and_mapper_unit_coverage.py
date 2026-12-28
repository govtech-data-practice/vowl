from __future__ import annotations

from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pytest
import sqlglot
from sqlglot import exp

from vowl.adapters.base import BaseAdapter
from vowl.adapters.ibis_adapter import IbisAdapter
from vowl.adapters.multi_source_adapter import MultiSourceAdapter
from vowl.contracts.check_reference_sql import SQLCheckReference
from vowl.contracts.models import get_schema, validate_contract
from vowl.executors.base import CheckResult
from vowl.mapper import DataSourceMapper


class StubCheckReference:
    def __init__(self, query: str | None, name: str | None = "check", check_type: str = "sql") -> None:
        self._check = {"query": query, "name": name, "type": check_type}

    def get_check(self):
        return self._check

    def get_check_name(self):
        name = self._check.get("name") or self._check.get("id")
        if name:
            return name
        check_type = self._check.get("metric") or self._check.get("dimension") or "check"
        return check_type


class StubSQLCheckReference(StubCheckReference):
    """A stub that counts as a SQL check, so a join in its query routes as multi-table."""


SQLCheckReference.register(StubSQLCheckReference)


class StubAdapter(BaseAdapter):
    def __init__(self, connection_results=None, run_results=None) -> None:
        super().__init__()
        self.connection_results = connection_results or {}
        self.run_results = run_results or []
        self.tested_tables: list[str] = []
        self.received_refs = []

    def test_connection(self, table_name: str):
        self.tested_tables.append(table_name)
        return self.connection_results.get(table_name)

    def run_checks(self, check_refs):
        self.received_refs.append(check_refs)
        return self.run_results


class StubExecutor:
    def __init__(self, results):
        self.results = results
        self.received_refs = None
        self.cleanup_called = False

    def run_batch_checks(self, check_refs):
        self.received_refs = check_refs
        return self.results

    def cleanup(self):
        self.cleanup_called = True


class StubFetchOneResult:
    def __init__(self, row):
        self._row = row

    def fetchone(self):
        return self._row


class StubConnection:
    def __init__(self, result, name: str = "duckdb") -> None:
        self.result = result
        self.name = name
        self.queries: list[str] = []

    def raw_sql(self, query: str):
        self.queries.append(query)
        return self.result


class DummyFrame:
    def __init__(self, dataframe: pd.DataFrame) -> None:
        self._dataframe = dataframe

    def to_pandas(self) -> pd.DataFrame:
        return self._dataframe.copy()


def test_base_adapter_default_row_count_and_connection_behaviors_warn():
    adapter = BaseAdapter()

    with pytest.warns(UserWarning, match="does not implement get_total_rows"):
        assert adapter.get_total_rows("users") == 0

    with pytest.warns(UserWarning, match="does not implement test_connection"):
        assert adapter.test_connection("users") == (
            "not supported: test_connection is not implemented for this adapter"
        )


def test_base_adapter_is_incompatible_by_default():
    adapter = BaseAdapter()

    assert adapter.is_compatible_with(StubAdapter()) is False


def test_is_multi_table_check_returns_false_without_query():
    adapter = MultiSourceAdapter({"users": StubAdapter()})

    assert adapter._is_multi_table_check(StubCheckReference(query=None)) is False


def _fk_contract(monkeypatch: pytest.MonkeyPatch, schemas: list[dict]):
    from vowl.contracts.contract import Contract
    from vowl.contracts.models import get_latest_version

    monkeypatch.setattr("vowl.contracts.contract.validate_contract", lambda data, version: None)
    return Contract(
        {
            "apiVersion": get_latest_version(),
            "kind": "DataContract",
            "version": "1.0.0",
            "id": "fk-routing",
            "status": "active",
            "schema": schemas,
        }
    )


def test_cross_table_fk_check_routes_as_multi_table(monkeypatch: pytest.MonkeyPatch):
    """A cross-schema foreign-key check references two tables, so it routes to
    the multi-source execution path."""
    from vowl.contracts.check_reference_generated import PropertyForeignKeyCheckReference

    contract = _fk_contract(
        monkeypatch,
        [
            {"name": "customers", "properties": [{"name": "id", "logicalType": "integer", "primaryKey": True}]},
            {
                "name": "orders",
                "properties": [
                    {
                        "name": "customer_id",
                        "logicalType": "integer",
                        "relationships": [{"type": "foreignKey", "to": "customers.id"}],
                    }
                ],
            },
        ],
    )
    ref = next(
        r
        for r in contract.get_check_references_by_schema()["orders"]
        if isinstance(r, PropertyForeignKeyCheckReference)
    )
    adapter = MultiSourceAdapter({"orders": StubAdapter(), "customers": StubAdapter()})
    assert adapter._detect_tables_in_query(ref.get_check()["query"]) == {"orders", "customers"}
    assert adapter._is_multi_table_check(ref) is True


def test_self_referential_fk_check_stays_single_table(monkeypatch: pytest.MonkeyPatch):
    """A self-referential foreign key references only one table (aliased twice),
    so it stays on the single-table path."""
    from vowl.contracts.check_reference_generated import PropertyForeignKeyCheckReference

    contract = _fk_contract(
        monkeypatch,
        [
            {
                "name": "employees",
                "properties": [
                    {"name": "id", "logicalType": "integer", "primaryKey": True},
                    {
                        "name": "manager_id",
                        "logicalType": "integer",
                        "relationships": [{"type": "foreignKey", "to": "employees.id"}],
                    },
                ],
            }
        ],
    )
    ref = next(
        r
        for r in contract.get_check_references_by_schema()["employees"]
        if isinstance(r, PropertyForeignKeyCheckReference)
    )
    adapter = MultiSourceAdapter({"employees": StubAdapter()})
    assert adapter._detect_tables_in_query(ref.get_check()["query"]) == {"employees"}
    assert adapter._is_multi_table_check(ref) is False


def test_test_connections_warns_for_inaccessible_and_accessible_unknown_tables():
    users_adapter = StubAdapter(
        connection_results={
            "users": "schema unavailable",
            "ghost": "missing table",
            "reachable": None,
        }
    )
    orders_adapter = StubAdapter()
    adapter = MultiSourceAdapter({"users": users_adapter, "orders": orders_adapter})
    refs = {
        "users": [
            StubCheckReference(
                query=(
                    "SELECT * FROM users "
                    "JOIN orders ON users.id = orders.id "
                    "JOIN ghost ON users.id = ghost.id "
                    "JOIN reachable ON users.id = reachable.id"
                )
            )
        ]
    }

    with pytest.warns(UserWarning) as caught:
        results = adapter.test_connections(refs)

    assert results["users"]["users"] == "schema unavailable"
    assert results["users"]["orders"] == "skipped: table defined in schema 'orders'"
    assert results["users"]["ghost"] == (
        "error: table 'ghost' not accessible via schema 'users' adapter: missing table"
    )
    assert "reachable" not in results["users"]
    assert users_adapter.tested_tables == ["users", "ghost", "reachable"]
    messages = [str(item.message) for item in caught]
    assert any("Connection test failed for schema 'users'" in message for message in messages)
    assert any("not accessible" in message and "ghost" in message for message in messages)
    assert any("not a defined schema but is accessible" in message for message in messages)


def test_run_checks_handles_empty_schema_missing_adapter_and_multi_table_cleanup():
    single_result = CheckResult("single", "PASSED", "ok", execution_time_ms=1)
    multi_result = CheckResult("multi", "PASSED", "ok", execution_time_ms=2)
    child_adapter = StubAdapter(run_results=[single_result])
    adapter = MultiSourceAdapter({"users": child_adapter})
    executor = StubExecutor([multi_result])
    adapter._get_executor = lambda check_type: executor  # type: ignore[method-assign]

    results = adapter.run_checks(
        {
            "empty": [],
            "missing": [StubCheckReference(query="SELECT * FROM missing", name=None)],
            "users": [
                StubCheckReference(query="SELECT * FROM users", name="single"),
                StubSQLCheckReference(
                    query="SELECT * FROM users JOIN orders ON users.id = orders.id",
                    name="multi",
                ),
            ],
        }
    )

    assert [result.check_name for result in results] == ["check", "single", "multi"]
    assert results[0].status == "ERROR"
    assert results[0].details == "No adapter configured for schema 'missing'"
    assert len(child_adapter.received_refs) == 1
    assert child_adapter.received_refs[0][0].get_check()["name"] == "single"
    assert executor.received_refs[0].get_check()["name"] == "multi"
    assert executor.cleanup_called is True


def test_mapper_stringifies_all_columns_when_error_column_is_unknown():
    mapper = DataSourceMapper()
    frame = DummyFrame(pd.DataFrame({"a": [1, None], "b": [2, 3]}))

    table, coerced_columns = mapper._build_arrow_with_column_fallback(
        frame,
        TypeError("Arrow conversion failed without a column name"),
    )

    assert coerced_columns == ["a", "b"]
    assert pa.types.is_string(table.schema.field("a").type) or pa.types.is_large_string(table.schema.field("a").type)
    assert pa.types.is_string(table.schema.field("b").type) or pa.types.is_large_string(table.schema.field("b").type)


def test_mapper_reraises_retry_error_after_full_dataframe_stringification(monkeypatch: pytest.MonkeyPatch):
    from vowl import mapper as mapper_module

    mapper = DataSourceMapper()
    frame = DummyFrame(pd.DataFrame({"a": [1, 2]}))

    def raise_arrow_error(*args, **kwargs):
        raise TypeError("Arrow conversion still failed")

    monkeypatch.setattr(
        mapper_module,
        "pa",
        SimpleNamespace(Table=SimpleNamespace(from_pandas=raise_arrow_error)),
    )

    with pytest.raises(TypeError, match="still failed"):
        mapper._build_arrow_with_column_fallback(
            frame,
            TypeError("Arrow conversion failed without a column name"),
        )


def test_ibis_adapter_reports_filter_state_and_compatibility_by_connection():
    shared_connection = StubConnection(StubFetchOneResult((1,)))
    adapter = IbisAdapter(shared_connection, filter_conditions={"users": {"field": "id", "operator": ">", "value": 0}})
    other_connection = StubConnection(StubFetchOneResult((1,)))

    assert adapter.has_filter_conditions is True
    assert adapter.is_compatible_with(StubAdapter()) is False
    assert adapter.is_compatible_with(IbisAdapter(other_connection)) is False
    # Filters do not affect compatibility. The multi-source executor merges
    # each table's own filters when it runs a join on the shared connection.
    assert adapter.is_compatible_with(IbisAdapter(shared_connection)) is True


def test_ibis_adapter_get_total_rows_uses_limited_subquery_when_capped():
    connection = StubConnection(StubFetchOneResult((5,)))
    adapter = IbisAdapter(connection)

    total_rows = adapter.get_total_rows("users", max_rows=10)

    assert total_rows == 5
    assert "LIMIT 10" in connection.queries[0]
    assert "COUNT(*)" in connection.queries[0]


def test_ibis_adapter_get_total_rows_returns_zero_for_unsupported_result_shape():
    adapter = IbisAdapter(StubConnection(object()))

    assert adapter.get_total_rows("users") == 0


@pytest.mark.parametrize(
    ("backend_name", "expected_dialect"),
    [
        ("pyspark", "spark"),
        ("databricks", "databricks"),
        ("duckdb", "duckdb"),
        # Unknown backends fall back to the ANSI-ish postgres dialect.
        ("some_unknown_backend", "postgres"),
    ],
)
def test_ibis_adapter_get_sql_dialect_maps_backend_name(backend_name, expected_dialect):
    adapter = IbisAdapter(StubConnection(StubFetchOneResult((1,)), name=backend_name))

    assert adapter.get_sql_dialect() == expected_dialect


def test_ibis_adapter_generates_backtick_identifiers_for_databricks():
    """Databricks/Spark quote identifiers with backticks, not double quotes."""
    from vowl.contracts.check_reference_generated import DeclaredColumnExistsCheckReference

    ast = sqlglot.select(exp.Count(this=exp.Star())).from_(
        sqlglot.select(exp.Column(this=exp.to_identifier("id", quoted=True)))
        .from_(exp.Table(this=exp.to_identifier("orders", quoted=True)))
        .limit(0)
        .subquery(alias="_vowl_column_exists")
    )
    query = DeclaredColumnExistsCheckReference._render_sql(ast, "databricks")

    assert "`id`" in query
    assert "`orders`" in query
    assert '"id"' not in query


def test_get_schema_raises_when_supported_schema_file_is_missing(monkeypatch: pytest.MonkeyPatch):
    from vowl.contracts import models as models_module

    models_module._schema_cache.clear()
    monkeypatch.setitem(models_module.SCHEMA_FILES, "v9.9.9", "definitely-missing.json")

    with pytest.raises(FileNotFoundError, match="Schema file not found"):
        get_schema("v9.9.9")


def test_validate_contract_requires_api_version_when_not_provided():
    with pytest.raises(ValueError, match="Contract does not specify an apiVersion"):
        validate_contract({})
