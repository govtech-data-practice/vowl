"""Tests for custom checks whose engine name matches a built-in executor."""

from __future__ import annotations

import warnings

import pandas as pd

from vowl.contracts.contract import Contract
from vowl.contracts.models import get_latest_version


def _custom_check_contract(engine: str, *, column_level: bool = False) -> dict:
    check = {
        "name": "custom_check",
        "type": "custom",
        "engine": engine,
        "implementation": "SELECT COUNT(*) FROM orders WHERE amount < 0",
    }
    property_def: dict = {"name": "amount", "logicalType": "integer"}
    schema: dict = {"name": "orders", "properties": [property_def]}
    if column_level:
        property_def["quality"] = [check]
    else:
        schema["quality"] = [check]
    return {
        "apiVersion": get_latest_version(),
        "kind": "DataContract",
        "version": "1.0.0",
        "id": "custom-engine-test",
        "status": "active",
        "schema": [schema],
    }


def _run(data: dict):
    import conftest

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return conftest._ORIGINAL_VALIDATE_DATA(Contract(data), df=pd.DataFrame({"amount": [1, -2, 3]}))


def test_custom_table_check_with_sql_engine_reports_unsupported_engine():
    result = _run(_custom_check_contract("sql"))
    errors = [cr for cr in result.check_results if cr.check_name == "custom_check"]
    assert len(errors) == 1
    error = errors[0]
    assert error.status == "ERROR"
    assert "no executor registered" in error.details
    assert "engine 'sql'" in error.details
    assert "AttributeError" not in error.details
    assert error.metadata.get("schema_name") == "orders"
    assert error.metadata.get("target") == "orders"


def test_custom_column_check_with_sql_engine_reports_unsupported_engine():
    result = _run(_custom_check_contract("sql", column_level=True))
    errors = [cr for cr in result.check_results if cr.check_name == "custom_check"]
    assert len(errors) == 1
    error = errors[0]
    assert error.status == "ERROR"
    assert "no executor registered" in error.details
    assert "engine 'sql'" in error.details
    assert "AttributeError" not in error.details
    assert error.metadata.get("schema_name") == "orders"
    assert error.metadata.get("target") == "orders.amount"


def test_custom_check_with_unknown_engine_keeps_the_missing_executor_error():
    result = _run(_custom_check_contract("soda"))
    errors = [cr for cr in result.check_results if cr.check_name == "custom_check"]
    assert len(errors) == 1
    error = errors[0]
    assert error.status == "ERROR"
    assert "no executor registered for engine 'soda'" in error.details
