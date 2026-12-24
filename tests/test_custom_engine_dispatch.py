"""How ``type: custom`` checks are dispatched to executors.

``engine: sql`` with a string ``implementation`` runs like ``type: sql``, with
``implementation`` as the query. Any other engine runs on the executor
registered under that name. Executors set on ``PooledAdapter`` and
``MultiSourceAdapter`` reach the adapters they wrap. See issues 77 and 83.
"""

from __future__ import annotations

import copy
from typing import Any

import conftest as test_conftest
import ibis
import pyarrow as pa
import pytest

import vowl.contracts.contract as contract_module
from vowl.adapters.ibis_adapter import IbisAdapter
from vowl.adapters.multi_source_adapter import MultiSourceAdapter
from vowl.adapters.pooled_adapter import PooledAdapter
from vowl.contracts.check_reference_custom import CustomCheckReference
from vowl.contracts.models import get_latest_version, validate_contract
from vowl.executors.base import BaseExecutor, CheckResult, SQLExecutor
from vowl.executors.multi_source_sql_executor import MultiSourceSQLExecutor

_run_validation = test_conftest._ORIGINAL_VALIDATE_DATA

_ORDERS = pa.table({"id": [1, 2, 3, 4], "customer_id": [1, 1, 2, 9], "amount": [10.0, -5.0, 20.0, -1.0]})
_CUSTOMERS = pa.table({"id": [1, 2], "name": ["a", "b"]})


@pytest.fixture(autouse=True)
def _skip_contract_validation(monkeypatch: pytest.MonkeyPatch):
    # ODCS rejects some of these contracts: a ``type: sql`` check needs an
    # operator, and a ``type: custom`` check may not carry one, or a ``query``.
    # Routing is what is tested here, so the schema check is skipped.
    monkeypatch.setattr(contract_module, "validate_contract", lambda data, version: None)


def _contract(schemas: list[dict]) -> contract_module.Contract:
    return contract_module.Contract(
        {
            "apiVersion": get_latest_version(),
            "kind": "DataContract",
            "version": "1.0.0",
            "id": "custom-engine-dispatch",
            "status": "active",
            "schema": copy.deepcopy(schemas),
        }
    )


def _orders_schema(quality: list[dict] | None = None, amount_quality: list[dict] | None = None) -> dict:
    amount: dict[str, Any] = {"name": "amount", "logicalType": "number"}
    if amount_quality:
        amount["quality"] = amount_quality
    schema: dict[str, Any] = {
        "name": "orders",
        "properties": [
            {"name": "id", "logicalType": "integer"},
            {"name": "customer_id", "logicalType": "integer"},
            amount,
        ],
    }
    if quality:
        schema["quality"] = quality
    return schema


def _customers_schema() -> dict:
    return {
        "name": "customers",
        "properties": [{"name": "id", "logicalType": "integer"}, {"name": "name", "logicalType": "string"}],
    }


def _con(**tables: pa.Table):
    con = ibis.duckdb.connect()
    for name, table in tables.items():
        con.create_table(name, table)
    return con


def _by_name(result) -> dict[str, CheckResult]:
    return {cr.check_name: cr for cr in result.check_results}


class _RecordingExecutor(BaseExecutor):
    """Passes every check and records which checks it saw."""

    seen: list[str] = []

    def run_single_check(self, check_ref) -> CheckResult:
        type(self).seen.append(check_ref.get_check_name())
        return CheckResult(
            check_name=check_ref.get_check_name(),
            status="PASSED",
            details="recorded",
            metadata=dict(check_ref.get_result_metadata()),
            execution_time_ms=0,
        )

    def run_batch_checks(self, check_refs) -> list[CheckResult]:
        return [self.run_single_check(ref) for ref in check_refs]


@pytest.fixture
def recording():
    class Recording(_RecordingExecutor):
        seen: list[str] = []

    return Recording


_NEGATIVE = "SELECT COUNT(*) FROM orders WHERE amount < 0"


def _validate(quality=None, amount_quality=None, adapter=None, **adapter_kwargs):
    contract = _contract([_orders_schema(quality=quality, amount_quality=amount_quality)])
    adapter = adapter or IbisAdapter(_con(orders=_ORDERS), **adapter_kwargs)
    return _by_name(_run_validation(contract, adapter=adapter))


def _failed_rows(check: CheckResult) -> list[dict]:
    return sorted(check.failed_rows.to_native().to_pylist(), key=lambda row: row["id"])


# 1. Issue 77's contract


def test_issue_77_contract_runs_as_sql_check():
    issue_77 = {"name": "custom_sql_impl", "type": "custom", "engine": "sql", "implementation": _NEGATIVE}
    raw = copy.deepcopy(_contract([_orders_schema(quality=[issue_77])]).contract_data)
    validate_contract(raw, get_latest_version())  # valid ODCS as written

    checks = _validate(
        quality=[
            {"name": "custom_sql_impl", "type": "custom", "engine": "sql", "implementation": _NEGATIVE},
            {"name": "sql_twin", "type": "sql", "query": _NEGATIVE},
        ]
    )

    custom, twin = checks["custom_sql_impl"], checks["sql_twin"]
    assert "AttributeError" not in (custom.details or "")
    assert "get_scalar_query" not in (custom.details or "")
    assert custom.status == twin.status
    assert custom.actual_value == twin.actual_value
    assert custom.metadata["engine"] == "sql"


# 2. Pass and fail with failed rows, table and column level


@pytest.mark.parametrize("level", ["table", "column"])
def test_engine_sql_passes_and_fails_like_type_sql(level):
    def place(checks: list[dict]) -> dict:
        return {"quality": checks} if level == "table" else {"amount_quality": checks}

    failing = _validate(
        **place(
            [
                {"name": "custom", "type": "custom", "engine": "sql", "implementation": _NEGATIVE, "mustBe": 0},
                {"name": "twin", "type": "sql", "query": _NEGATIVE, "mustBe": 0},
            ]
        )
    )
    assert failing["custom"].status == failing["twin"].status == "FAILED"
    assert failing["custom"].actual_value == failing["twin"].actual_value == 2
    assert _failed_rows(failing["custom"]) == _failed_rows(failing["twin"])
    assert [row["id"] for row in _failed_rows(failing["custom"])] == [2, 4]

    positive = "SELECT COUNT(*) FROM orders WHERE amount > 1000"
    passing = _validate(
        **place([{"name": "custom", "type": "custom", "engine": "sql", "implementation": positive, "mustBe": 0}])
    )
    assert passing["custom"].status == "PASSED"


# 3. Security validation


def test_engine_sql_write_query_fails_security_validation():
    checks = _validate(
        quality=[{"name": "custom", "type": "custom", "engine": "sql", "implementation": "DELETE FROM orders"}]
    )
    assert checks["custom"].status == "ERROR"
    assert "Security validation failed" in checks["custom"].details


# 4. Filter conditions


def test_engine_sql_applies_filter_conditions():
    checks = _validate(
        quality=[
            {"name": "custom", "type": "custom", "engine": "sql", "implementation": _NEGATIVE, "mustBe": 0},
            {"name": "twin", "type": "sql", "query": _NEGATIVE, "mustBe": 0},
        ],
        filter_conditions={"orders": {"field": "id", "operator": ">=", "value": 3}},
    )
    assert checks["custom"].actual_value == checks["twin"].actual_value == 1


# 5. Object implementation


@pytest.mark.parametrize("level", ["table", "column"])
def test_engine_sql_object_implementation_is_an_error(level):
    check = {"name": "custom", "type": "custom", "engine": "sql", "implementation": {"query": _NEGATIVE}}
    checks = _validate(quality=[check]) if level == "table" else _validate(amount_quality=[check])
    assert checks["custom"].status == "ERROR"
    assert checks["custom"].details == "Custom check with engine 'sql' needs a string implementation (the SQL query)."


# 6. and 7. Custom engines


class _ImplementationSQLExecutor(SQLExecutor):
    """Runs a custom check's ``implementation`` as a scalar SQL query on the adapter."""

    def run_single_check(self, check_ref) -> CheckResult:
        assert isinstance(check_ref, CustomCheckReference)
        table = self.adapter.run_arrow_query(check_ref.get_check()["implementation"])
        return check_ref.build_result(actual_value=table.column(0)[0].as_py(), execution_time_ms=0)

    def run_batch_checks(self, check_refs) -> list[CheckResult]:
        return [self.run_single_check(ref) for ref in check_refs]


def test_custom_engine_runs_registered_executors(recording):
    adapter = IbisAdapter(_con(orders=_ORDERS))
    adapter.set_executors({**adapter.get_executors(), "xxx": recording, "spark-sql": _ImplementationSQLExecutor})
    checks = _validate(
        quality=[
            {"name": "recorded", "type": "custom", "engine": "xxx", "implementation": "anything"},
            {"name": "own_sql", "type": "custom", "engine": "spark-sql", "implementation": _NEGATIVE, "mustBe": 2},
        ],
        adapter=adapter,
    )
    assert recording.seen == ["recorded"]
    assert checks["recorded"].status == "PASSED"
    assert checks["own_sql"].status == "PASSED"
    assert checks["own_sql"].actual_value == 2
    assert checks["own_sql"].metadata["engine"] == "spark-sql"


def test_custom_engine_without_executor_is_an_error():
    checks = _validate(quality=[{"name": "c", "type": "custom", "engine": "xxx", "implementation": "anything"}])
    assert checks["c"].status == "ERROR"
    assert "no executor registered for engine 'xxx'" in checks["c"].details


# 8. type: sql next to custom checks


def test_type_sql_runs_next_to_custom_checks(recording):
    adapter = IbisAdapter(_con(orders=_ORDERS))
    adapter.set_executors({**adapter.get_executors(), "xxx": recording})
    checks = _validate(
        quality=[
            {"name": "recorded", "type": "custom", "engine": "xxx", "implementation": "anything"},
            {"name": "unregistered", "type": "custom", "engine": "yyy", "implementation": "anything"},
            {"name": "custom_sql", "type": "custom", "engine": "sql", "implementation": _NEGATIVE, "mustBe": 2},
            {"name": "plain_sql", "type": "sql", "query": _NEGATIVE, "mustBe": 2},
        ],
        adapter=adapter,
    )
    assert checks["plain_sql"].status == "PASSED"
    assert checks["custom_sql"].status == "PASSED"
    assert checks["recorded"].status == "PASSED"
    assert checks["unregistered"].status == "ERROR"


# 9. PooledAdapter


def test_pooled_adapter_passes_executors_to_instances(recording):
    con = _con(orders=_ORDERS)
    pooled = PooledAdapter(factory=lambda: IbisAdapter(con), max_concurrency=1, executors={"xxx": recording})
    quality = [
        {"name": "recorded", "type": "custom", "engine": "xxx", "implementation": "anything"},
        {"name": "plain_sql", "type": "sql", "query": _NEGATIVE, "mustBe": 2},
    ]

    checks = _validate(quality=quality, adapter=pooled)
    assert recording.seen == ["recorded"]
    assert checks["recorded"].status == "PASSED"
    assert checks["plain_sql"].status == "PASSED"


def test_pooled_adapter_set_executors_reaches_existing_instances(recording):
    con = _con(orders=_ORDERS)
    pooled = PooledAdapter(factory=lambda: IbisAdapter(con), max_concurrency=1, executors={"xxx": BaseExecutor})
    quality = [
        {"name": "recorded", "type": "custom", "engine": "xxx", "implementation": "anything"},
        {"name": "plain_sql", "type": "sql", "query": _NEGATIVE, "mustBe": 2},
    ]
    _validate(quality=[quality[1]], adapter=pooled)
    assert pooled._all_instances, "the first run should have created an instance"

    pooled.set_executors({"xxx": recording})
    pooled.set_executors({"xxx": recording})
    checks = _validate(quality=quality, adapter=pooled)

    assert recording.seen == ["recorded"]
    assert checks["plain_sql"].status == "PASSED"
    (instance,) = pooled._all_instances
    assert set(instance.get_executors()) == {"sql", "xxx"}


# 10. MultiSourceAdapter


def test_multi_source_set_executors_reaches_children_and_keeps_joins(recording):
    con = _con(orders=_ORDERS, customers=_CUSTOMERS)
    pooled = PooledAdapter(factory=lambda: IbisAdapter(con), max_concurrency=1)
    quality = [
        {"name": "recorded", "type": "custom", "engine": "xxx", "implementation": "anything"},
        {"name": "join", "type": "sql", "query": _JOIN, "mustBe": 1},
    ]
    contract = _contract([_orders_schema(quality=quality), _customers_schema()])
    adapters = MultiSourceAdapter({"orders": IbisAdapter(con), "customers": pooled})
    adapters.set_executors({**adapters.get_executors(), "xxx": recording})

    checks = _by_name(_run_validation(contract, adapters=adapters))

    assert recording.seen == ["recorded"]
    assert checks["recorded"].status == "PASSED"
    assert checks["join"].status == "PASSED"
    assert adapters.get_executors()["sql"] is MultiSourceSQLExecutor
    for child in adapters.adapters.values():
        assert child.get_executors().get("xxx") is recording
        assert child.get_executors().get("sql") is not MultiSourceSQLExecutor


def test_multi_source_set_executors_reaches_shared_adapter_copies(recording):
    adapter = IbisAdapter(_con(orders=_ORDERS, customers=_CUSTOMERS))
    with pytest.warns(UserWarning, match="only 1 input adapter"):
        adapters = MultiSourceAdapter({"orders": adapter, "customers": adapter})
    adapters.set_executors({**adapters.get_executors(), "xxx": recording})
    for child in adapters.adapters.values():
        assert set(child.get_executors()) == {"sql", "xxx"}


# 12. Result metadata


def test_engine_sql_check_definition_has_query_and_contract_definition_does_not():
    checks = _validate(
        quality=[{"name": "custom", "type": "custom", "engine": "sql", "implementation": _NEGATIVE, "mustBe": 2}]
    )
    metadata = checks["custom"].metadata
    assert metadata["check_definition"]["query"] == _NEGATIVE
    assert metadata["check_definition"]["implementation"] == _NEGATIVE
    assert "query" not in metadata["contract_definition"]
    assert metadata["contract_definition"]["implementation"] == _NEGATIVE


# 11. Multi-table routing under MultiSourceAdapter


@pytest.fixture
def multi_source_reached(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Names of the checks MultiSourceSQLExecutor is asked to run."""
    reached: list[str] = []
    original = MultiSourceSQLExecutor.run_batch_checks

    def spy(self, check_refs):
        reached.extend(ref.get_check_name() for ref in check_refs)
        return original(self, check_refs)

    monkeypatch.setattr(MultiSourceSQLExecutor, "run_batch_checks", spy)
    return reached


_JOIN = "SELECT COUNT(*) FROM orders o LEFT JOIN customers c ON o.customer_id = c.id WHERE c.id IS NULL"


def test_engine_sql_multi_table_check_runs_through_multi_source_sql(multi_source_reached):
    quality = [
        {"name": "custom_join", "type": "custom", "engine": "sql", "implementation": _JOIN, "mustBe": 0},
        {"name": "sql_join", "type": "sql", "query": _JOIN, "mustBe": 0},
    ]
    contract = _contract([_orders_schema(quality=quality), _customers_schema()])
    con = _con(orders=_ORDERS, customers=_CUSTOMERS)
    adapters = MultiSourceAdapter({"orders": IbisAdapter(con), "customers": IbisAdapter(con)})

    checks = _by_name(_run_validation(contract, adapters=adapters))

    assert sorted(multi_source_reached) == ["custom_join", "sql_join"]
    assert checks["custom_join"].status == checks["sql_join"].status == "FAILED"
    assert checks["custom_join"].actual_value == checks["sql_join"].actual_value == 1


def test_soda_check_with_multi_table_query_does_not_reach_multi_source_sql(recording, multi_source_reached):
    reached = multi_source_reached

    soda_check = {
        "name": "soda_join",
        "type": "custom",
        "engine": "soda",
        "implementation": "checks for orders:\n  - row_count > 0",
        "query": "SELECT COUNT(*) FROM orders o JOIN customers c ON o.customer_id = c.id",
    }
    contract = _contract([_orders_schema(quality=[soda_check]), _customers_schema()])
    con = _con(orders=_ORDERS, customers=_CUSTOMERS)
    orders = IbisAdapter(con)
    orders.set_executors({**orders.get_executors(), "soda": recording})
    adapters = MultiSourceAdapter({"orders": orders, "customers": IbisAdapter(con)})

    result = _run_validation(contract, adapters=adapters)

    check = _by_name(result)["soda_join"]
    assert reached == [], f"soda check reached MultiSourceSQLExecutor: {check.status} {check.details}"
    assert recording.seen == ["soda_join"]
    assert check.status == "PASSED"
