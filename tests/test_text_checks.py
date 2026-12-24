"""ODCS ``type: text`` checks: their own reference type, reported as ERROR and not run (issue 87)."""

from __future__ import annotations

import json

import ibis
import pandas as pd
import pytest

from vowl import validate_data as _validate_data
from vowl.adapters import IbisAdapter
from vowl.contracts.check_reference_text import (
    TEXT_CHECK_MESSAGE,
    TextColumnCheckReference,
    TextTableCheckReference,
)
from vowl.contracts.check_reference_unsupported import UnsupportedCheckReference
from vowl.contracts.contract import Contract

# Bound at import so conftest's golden fixture does not swap it out.
_run_validation = _validate_data
del _validate_data

_TABLE_TEXT = {"name": "orders_reviewed", "type": "text", "description": "Orders are reviewed weekly."}
_COLUMN_TEXT = {"name": "amount_sensible", "type": "text", "description": "Amounts should look sensible."}


def _contract(*, with_customers: bool = False) -> Contract:
    schema = [
        {
            "name": "orders",
            "quality": [_TABLE_TEXT],
            "properties": [
                {"name": "order_id", "logicalType": "integer"},
                {"name": "amount", "logicalType": "number", "quality": [_COLUMN_TEXT]},
            ],
        }
    ]
    if with_customers:
        schema.append(
            {
                "name": "customers",
                "properties": [
                    {
                        "name": "customer_id",
                        "logicalType": "integer",
                        "quality": [{"name": "customer_note", "type": "text", "description": "Ids are stable."}],
                    }
                ],
            }
        )
    return Contract(
        {
            "apiVersion": "v3.1.0",
            "kind": "DataContract",
            "id": "text-checks",
            "version": "1.0.0",
            "status": "active",
            "schema": schema,
        }
    )


_ORDERS = pd.DataFrame({"order_id": [1, 2, 3], "amount": [10.0, 20.0, 30.0]})


@pytest.fixture
def result():
    return _run_validation(contract=_contract(), df=_ORDERS)


def _text_results(result):
    return {cr.check_name: cr for cr in result.check_results if cr.check_name in {"orders_reviewed", "amount_sensible"}}


def test_text_checks_build_text_references_at_both_levels():
    refs = _contract().get_check_references_by_schema()["orders"]
    by_name = {r.get_check_name(): r for r in refs}

    table_ref = by_name["orders_reviewed"]
    column_ref = by_name["amount_sensible"]
    assert type(table_ref) is TextTableCheckReference
    assert type(column_ref) is TextColumnCheckReference
    assert not isinstance(table_ref, UnsupportedCheckReference)
    assert not isinstance(column_ref, UnsupportedCheckReference)

    assert table_ref.get_schema_name() == "orders"
    assert column_ref.get_schema_name() == "orders"
    assert column_ref.get_column_name() == "amount"
    assert column_ref.get_description() == "Amounts should look sensible."


def test_text_checks_end_as_error_with_their_own_message(result):
    text = _text_results(result)
    assert set(text) == {"orders_reviewed", "amount_sensible"}
    for cr in text.values():
        assert cr.status == "ERROR"
        assert cr.details == TEXT_CHECK_MESSAGE
        assert cr.metadata["schema_name"] == "orders"
        assert cr.metadata["check_definition"]["type"] == "text"
    assert text["amount_sensible"].metadata["target"] == "orders.amount"
    # The other checks still run
    assert any(cr.status == "PASSED" for cr in result.check_results)


def test_text_checks_through_multi_source_adapter():
    con = ibis.duckdb.connect()
    con.create_table("orders", _ORDERS)
    con.create_table("customers", pd.DataFrame({"customer_id": [1, 2]}))
    adapter = IbisAdapter(con)
    result = _run_validation(_contract(with_customers=True), adapters={"orders": adapter, "customers": adapter})

    text = [cr for cr in result.check_results if cr.metadata.get("check_definition", {}).get("type") == "text"]
    assert {cr.check_name for cr in text} == {"orders_reviewed", "amount_sensible", "customer_note"}
    assert all(cr.status == "ERROR" and cr.details == TEXT_CHECK_MESSAGE for cr in text)
    assert {cr.metadata["schema_name"] for cr in text} == {"orders", "customers"}


def test_text_checks_in_summary_and_results_df(result):
    errors = sum(cr.status == "ERROR" for cr in result.check_results)
    assert errors == 2
    assert result.summary["validation_summary"]["errors"] == errors

    df = result.get_check_results_df().to_pandas()
    rows = df[df["check_name"].isin(["orders_reviewed", "amount_sensible"])]
    assert set(rows["status"]) == {"ERROR"}


def test_text_checks_in_annotated_output_and_save(result, tmp_path):
    # Annotated output builds without the text checks breaking it
    result.get_annotated_output()

    result.save(str(tmp_path), prefix="r")
    summary = json.loads((tmp_path / "r_summary.json").read_text())
    assert summary["validation_summary"]["errors"] == 2
    saved = pd.read_csv(tmp_path / "r_check_results.csv")
    text_rows = saved[saved["check_name"].isin(["orders_reviewed", "amount_sensible"])]
    assert set(text_rows["status"]) == {"ERROR"}
