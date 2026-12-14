"""Send vowl validation runs for a small catalog of contracts to the local OTel stack.

Each round validates every contract in CATALOG against a random sample of its
data, so pass rates move between rounds and the dashboard has something to
draw. Run from the repo root (or use `make otel-add-vowl-runs` in this folder):

    uv run python examples/6_dq_metrics/otel_stack/send_sample_runs.py --runs 5
    uv run python examples/6_dq_metrics/otel_stack/send_sample_runs.py --contracts payroll,retail
    uv run python examples/6_dq_metrics/otel_stack/send_sample_runs.py --protocol http/protobuf
"""

import argparse
import tempfile
import time
import warnings
from dataclasses import dataclass
from pathlib import Path

import ibis
import pandas as pd

from vowl import validate_data
from vowl.adapters import IbisAdapter
from vowl.contracts import Contract

REPO_ROOT = Path(__file__).resolve().parents[3]
TESTS = REPO_ROOT / "tests"
REL = TESTS / "relationships"

HDB_CONTRACT = Path(__file__).resolve().parents[1] / "hdb_resale" / "hdb_resale_data_contract.yaml"

ENDPOINTS = {"grpc": "http://localhost:4317", "http/protobuf": "http://localhost:4318"}


@dataclass
class Entry:
    """One contract in the catalog and the CSV behind each of its schemas."""

    contract: Path
    tables: dict[str, tuple[Path, dict | str | None]]  # schema name -> (CSV, pandas dtype)


# Each contract's `domain` field (hr, retail) is exported as the
# vowl.domain attribute, so the dashboard can group the catalog by domain.
CATALOG = {
    "payroll": Entry(TESTS / "employee" / "employee_payroll_datacontract.yaml",
                     {"demo_employee_payroll": (TESTS / "employee" / "demo_employee_payroll.csv", None),
                      "demo_employee_list": (TESTS / "employee" / "demo_employee_list.csv", None)}),
    "org": Entry(REL / "org_datacontract.yaml",
                 {"employees": (REL / "employees.csv",
                                {"employee_id": "Int64", "manager_id": "Int64", "employee_name": "string"})}),
    "retail": Entry(REL / "retail_datacontract.yaml",
                    {"customers": (REL / "customers.csv", {"customer_id": "Int64", "customer_name": "string"}),
                     "orders": (REL / "orders.csv", {"order_id": "Int64", "customer_id": "Int64", "amount": "Int64"})}),
    "catalog": Entry(REL / "catalog_datacontract.yaml",
                     {"products": (REL / "products.csv", "string"),
                      "order_items": (REL / "order_items.csv",
                                      {"item_id": "Int64", "category": "string", "sku": "string", "qty": "Int64"})}),
}


# Schema drift: on odd rounds this table arrives without this column, so its
# checks end in ERROR and the row numbers of that run are marked approximate.
DRIFT = ("retail", "orders", "amount")


def load(entry: Entry) -> dict[str, pd.DataFrame]:
    frames = {}
    for schema, (csv, dtype) in entry.tables.items():
        df = pd.read_csv(csv, dtype=dtype, low_memory=False)
        # CSVs without a dtype have mixed-type columns on purpose. Blank them so they load as text.
        frames[schema] = df.fillna("") if dtype is None else df
    return frames


def sample(df: pd.DataFrame, frac: float, seed: int) -> pd.DataFrame:
    return df.sample(n=max(1, round(len(df) * frac)), random_state=seed)


def catalog_runs(names, rounds):
    data = {name: load(CATALOG[name]) for name in names}
    for index in range(rounds):
        fraction = 0.5 + 0.5 * (index + 1) / rounds
        for name in names:
            frames = {}
            for schema, frame in data[name].items():
                frame = sample(frame, fraction, seed=index)
                if index % 2 == 0 and (name, schema) == DRIFT[:2]:
                    frame = frame.drop(columns=[DRIFT[2]])
                frames[schema] = frame
            yield str(CATALOG[name].contract), frames, name, f"{name}_{index + 1}", index > 0 and name == names[0]


def hdb_runs(csv_paths):
    contract = Contract.load(str(HDB_CONTRACT))
    (schema,) = contract.get_schema_names()
    for index, path in enumerate(csv_paths):
        frame = pd.read_csv(path, low_memory=False, dtype={"block": str})
        yield contract, {schema: frame}, path.stem, f"{path.stem}_{index + 1}", index > 0


def run_validation(contract, frames, dataset, artifact_name, args, out_dir, engine):
    connection = ibis.duckdb.connect()
    try:
        for schema, frame in frames.items():
            connection.create_table(schema, frame)
        result = validate_data(
            contract=contract, adapters={schema: IbisAdapter(connection) for schema in frames}
        )
        result.save(out_dir, prefix=artifact_name, outputs=["annotated_table", "dq_metrics"])
        if engine is not None:
            from postgres_results import write_run

            count = write_run(result, dataset, args.service_name, engine)
            print(f"Run {result.run_id}: stored {count:,} per-check failed rows in PostgreSQL")
        run_id = result.export_otel(
            endpoint=ENDPOINTS[args.protocol],
            protocol=args.protocol,
            service_name=args.service_name,
            custom_attributes={"deployment.environment": "local", "dataset": dataset},
            max_failed_rows_sample=0 if args.hdb_csv else 3,
        )
        summary = result.summary["validation_summary"]
        approximate = any(result.get_dq_metrics_df(by="schema")["approximate"])
        print(f"{artifact_name}: {summary['passed']}/{summary['total_checks']} checks passed, "
              f"rows {'approximate' if approximate else 'exact'}, run_id={run_id}")
    finally:
        connection.disconnect()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=3, help="rounds, each validates every contract")
    inputs = parser.add_mutually_exclusive_group()
    inputs.add_argument("--contracts", help=f"comma-separated subset of {','.join(CATALOG)}, or all")
    inputs.add_argument("--hdb-csv", nargs="+", type=Path, help="validate each HDB CSV in full")
    parser.add_argument("--protocol", choices=sorted(ENDPOINTS), default="grpc")
    parser.add_argument("--service-name")
    parser.add_argument("--sleep", type=float, default=2.0, help="seconds between rounds or HDB CSVs")
    parser.add_argument("--store-postgres", action="store_true", help="write Grafana snapshots to PostgreSQL")
    args = parser.parse_args()
    if args.runs < 1 or args.sleep < 0:
        parser.error("--runs must be positive and --sleep must be nonnegative")
    for path in args.hdb_csv or []:
        if not path.is_file():
            parser.error(f"file not found: {path}")
    names = list(CATALOG) if args.contracts in (None, "all") else args.contracts.split(",")
    unknown = set(names) - set(CATALOG)
    if unknown:
        parser.error(f"unknown contracts: {', '.join(sorted(unknown))}")
    args.service_name = args.service_name or ("hdb-dq" if args.hdb_csv else "vowl-local-smoke")

    warnings.filterwarnings("ignore", message="Arrow type conversion failed")
    out_dir = tempfile.mkdtemp(prefix="vowl-otel-")
    engine = None
    if args.store_postgres:
        import os

        from sqlalchemy import create_engine

        engine = create_engine(
            os.environ.get("DQ_POSTGRES_URL", "postgresql+psycopg2://vowl:vowl@127.0.0.1:55432/dq")
        )
    try:
        runs = hdb_runs(args.hdb_csv) if args.hdb_csv else catalog_runs(names, args.runs)
        for contract, frames, dataset, artifact_name, wait_before_run in runs:
            if wait_before_run:
                time.sleep(args.sleep)
            run_validation(contract, frames, dataset, artifact_name, args, out_dir, engine)
    finally:
        if engine is not None:
            engine.dispose()


if __name__ == "__main__":
    main()
