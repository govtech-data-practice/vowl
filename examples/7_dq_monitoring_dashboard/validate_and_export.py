"""Validate synthetic HDB CSVs, store drill-down data, and export OpenTelemetry."""

import argparse
import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path

import ibis
import pandas as pd
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import JSONB

from vowl import ValidationConfig, validate_data
from vowl.adapters import IbisAdapter
from vowl.contracts import Contract

DEFAULT_PG_URL = "postgresql+psycopg2://grafana:grafana@localhost:5432/dq"
OTLP_PORTS = {"grpc": 4317, "http/protobuf": 4318}


def check_dimension(check):
    definition = check.metadata.get("check_definition") or {}
    return check.metadata.get("dimension") or definition.get("dimension") or "unknown"


def display_value(value):
    return None if value is None else str(value)


def write_run(result, dataset, service, timestamp, engine):
    """Write a single run and its drill-down data in one transaction."""
    row_metrics = result.get_dq_metrics_df(by="schema").to_pandas().iloc[0]
    summary = result.summary["validation_summary"]
    metadata = result.contract_data
    run = {
        "run_id": result.run_id,
        "timestamp": timestamp,
        "dataset": dataset,
        "service": service,
        "domain": metadata.get("domain") or "",
        "contract": metadata.get("name") or "",
        "total_records": row_metrics["total_rows"],
        "valid_records": row_metrics["passed_rows"],
        "failed_records": row_metrics["failed_rows"],
        "record_pass_rate": row_metrics["pass_rate"],
        "approximate": row_metrics["approximate"],
        "total_rules": summary["total_checks"],
        "passed_rules": summary["passed"],
        "failed_rules": summary["failed"] + summary["errors"],
        "rule_pass_rate": summary["success_rate"] / 100,
    }

    checks = []
    for check in result.check_results:
        metadata = check.metadata
        definition = metadata.get("check_definition") or {}
        checks.append(
            {
                "run_id": result.run_id,
                "check_name": check.check_name,
                "status": check.status,
                "dimension": check_dimension(check),
                "schema_name": metadata.get("schema_name"),
                "target": metadata.get("target"),
                "description": definition.get("description") or check.details,
                "query": metadata.get("rendered_implementation") or definition.get("query"),
                "expected_value": display_value(check.expected_value),
                "actual_value": display_value(check.actual_value),
                "failed_row_count": check.failed_rows_count,
            }
        )

    check_df = pd.DataFrame(checks)
    dimensions = (
        result.get_dq_metrics_df(by="dimension")
        .to_pandas()
        .rename(
            columns={
                "failed_rows": "failed_records",
                "total_rows": "total_records",
                "pass_rate": "record_pass_rate",
            }
        )
    )
    dimensions = dimensions[["dimension", "failed_records", "total_records", "record_pass_rate", "approximate"]]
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
            failed = frame.to_pandas()
            columns = [c for c in failed if not c.startswith("__vowl_") and c not in {"check_id", "tables_in_query"}]
            # JSON preserves the source columns and maps pandas missing values to null.
            records = json.loads(failed[columns].to_json(orient="records"))
            data = pd.DataFrame(
                {
                    "run_id": result.run_id,
                    "check_name": check_name,
                    "target": target,
                    "record": records,
                }
            )
            data.to_sql(
                "failed_rows", connection, if_exists="append", index=False, dtype={"record": JSONB()}, chunksize=5000
            )
            total_written += len(data)
    return total_written


def run_one(contract, csv_path, args, engine):
    dataset = csv_path.stem
    timestamp = datetime.now(UTC)
    (schema_name,) = contract.get_schema_names()
    frame = pd.read_csv(csv_path, low_memory=False, dtype={"block": str})
    connection = ibis.duckdb.connect()
    try:
        connection.create_table(schema_name, frame)
        result = validate_data(
            contract=contract,
            adapters={schema_name: IbisAdapter(connection)},
            config=ValidationConfig(max_failed_rows=-1),
        )
        print(f"\n{csv_path} | {len(frame):,} rows")
        result.print_summary()
        count = write_run(result, dataset, args.service_name, timestamp, engine)
        endpoint = args.otlp_endpoint or f"http://localhost:{OTLP_PORTS[args.protocol]}"
        run_id = result.export_otel(
            endpoint=endpoint,
            protocol=args.protocol,
            service_name=args.service_name,
            custom_attributes={"dataset": dataset},
            max_failed_rows_sample=args.max_failed_rows_sample,
        )
        print(f"Run {run_id}: wrote {count:,} per-check failed rows to PostgreSQL")
    finally:
        connection.disconnect()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--contract", required=True, type=Path)
    parser.add_argument("--csv", required=True, type=Path, nargs="+")
    parser.add_argument("--service-name", default="hdb-dq")
    parser.add_argument("--protocol", choices=tuple(OTLP_PORTS), default="grpc")
    parser.add_argument("--otlp-endpoint", default=os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"))
    parser.add_argument("--pg-url", default=os.environ.get("DQ_POSTGRES_URL", DEFAULT_PG_URL))
    parser.add_argument("--sleep", type=float, default=1.0, help="Seconds between validations")
    parser.add_argument(
        "--max-failed-rows-sample", type=int, default=0, help="Rows to attach to spans and logs per check"
    )
    args = parser.parse_args()
    for path in [args.contract, *args.csv]:
        if not path.is_file():
            parser.error(f"file not found: {path}")
    if args.max_failed_rows_sample < 0 or args.sleep < 0:
        parser.error("--max-failed-rows-sample and --sleep must be nonnegative")

    contract = Contract.load(str(args.contract))
    if len(contract.get_schema_names()) != 1:
        parser.error("the example expects a contract with exactly one schema")

    engine = create_engine(args.pg_url)
    try:
        for index, csv_path in enumerate(args.csv):
            if index:
                time.sleep(args.sleep)
            run_one(contract, csv_path, args, engine)
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
