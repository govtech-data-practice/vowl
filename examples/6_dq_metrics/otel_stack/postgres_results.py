"""Persist validation snapshots and failed records for the Grafana dashboards."""

import json
import warnings
from collections import defaultdict

import pandas as pd
from sqlalchemy.dialects.postgresql import JSONB


def roll_up_rows(rows):
    """Sum attributed counts across schemas and derive a weighted pass rate."""
    attributable = rows.dropna(subset=["total_rows", "failed_rows"])
    total = None if attributable.empty else int(attributable["total_rows"].sum())
    failed = None if attributable.empty else int(attributable["failed_rows"].sum())
    valid = None if total is None else max(total - failed, 0)
    return {
        "total_records": total,
        "valid_records": valid,
        "failed_records": failed,
        "record_pass_rate": valid / total if total else None,
        "approximate": bool(rows["approximate"].any()),
    }


def check_dimension(check):
    definition = check.metadata.get("check_definition") or {}
    return check.metadata.get("dimension") or definition.get("dimension") or "unknown"


def display_value(value):
    return None if value is None else str(value)


def write_run(result, dataset, service, engine):
    """Write a single run and its drill-down data in one transaction."""
    row_metrics = roll_up_rows(result.get_dq_metrics_df(by="schema").to_pandas())
    summary = result.summary["validation_summary"]
    metadata = result.contract_data
    run = {
        "run_id": result.run_id,
        "timestamp": result.get_dq_metrics()["run_started_at"],
        "dataset": dataset,
        "service": service,
        "domain": metadata.get("domain") or "",
        "contract": metadata.get("name") or "",
        "total_records": row_metrics["total_records"],
        "valid_records": row_metrics["valid_records"],
        "failed_records": row_metrics["failed_records"],
        "record_pass_rate": row_metrics["record_pass_rate"],
        "approximate": row_metrics["approximate"],
        "total_rules": summary["total_checks"],
        "passed_rules": summary["passed"],
        "failed_rules": summary["failed"] + summary["errors"],
        "rule_pass_rate": summary["success_rate"] / 100,
    }

    checks = []
    check_ids_by_key = defaultdict(list)
    for check_id, check in enumerate(result.check_results, start=1):
        metadata = check.metadata
        definition = metadata.get("check_definition") or {}
        target = metadata.get("target") or metadata.get("schema_name")
        check_ids_by_key[target, check.check_name].append(check_id)
        checks.append(
            {
                "run_id": result.run_id,
                "check_id": check_id,
                "check_name": check.check_name,
                "status": check.status,
                "dimension": check_dimension(check),
                "schema_name": metadata.get("schema_name"),
                "target": target,
                "description": definition.get("description") or check.details,
                "query": metadata.get("rendered_implementation") or definition.get("query"),
                "expected_value": display_value(check.expected_value),
                "actual_value": display_value(check.actual_value),
                "failed_row_count": check.failed_rows_count,
            }
        )

    check_df = pd.DataFrame(checks)
    dimension_rows = result.get_dq_metrics_df(by="dimension").to_pandas()
    dimensions = pd.DataFrame.from_records(
        (
            {"dimension": dimension, **roll_up_rows(rows)}
            for dimension, rows in dimension_rows.groupby("dimension")
        ),
        columns=["dimension", "total_records", "valid_records", "failed_records", "record_pass_rate", "approximate"],
    ).drop(columns="valid_records")
    if checks:
        counts = check_df.assign(passed=check_df["status"].eq("PASSED")).groupby("dimension")["passed"]
        counts = counts.agg(rules_passed="sum", rules_total="size")
        counts["rule_pass_rate"] = counts["rules_passed"] / counts["rules_total"]
        dimensions = counts.reset_index().merge(dimensions, on="dimension", how="outer")
    dimensions["run_id"] = result.run_id

    total_written = 0
    with engine.begin() as connection:
        pd.DataFrame([run]).to_sql("dq_run_metrics", connection, if_exists="append", index=False)
        if checks:
            check_df.to_sql("dq_check_details", connection, if_exists="append", index=False)
        if not dimensions.empty:
            dimensions.to_sql("dq_dimension_metrics", connection, if_exists="append", index=False)

        for output_key, frame in result.get_output_dfs().items():
            if not len(frame):
                continue
            target, _, check_name = output_key.rpartition("::")
            check_ids = check_ids_by_key[target, check_name]
            if len(check_ids) != 1:
                warnings.warn(f"Run {result.run_id}: cannot identify failed rows for {output_key!r}", stacklevel=2)
                continue
            failed = frame.to_pandas()
            columns = [c for c in failed if not c.startswith("__vowl_") and c not in {"check_id", "tables_in_query"}]
            # JSON preserves the source columns and maps pandas missing values to null.
            records = json.loads(failed[columns].to_json(orient="records"))
            data = pd.DataFrame(
                {
                    "run_id": result.run_id,
                    "check_id": check_ids[0],
                    "record": records,
                }
            )
            data.to_sql(
                "failed_rows", connection, if_exists="append", index=False, dtype={"record": JSONB()}, chunksize=5000
            )
            total_written += len(data)
    return total_written
