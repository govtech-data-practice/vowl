# Local OpenTelemetry stack

This folder runs a full OpenTelemetry backend on your machine, sends it vowl
validation runs for a small catalog of four data contracts, and shows the
results in Grafana. The stack also stores validation snapshots and failed records in
PostgreSQL and can validate synthetic Singapore HDB resale flat prices data. Use it to
answer two questions:

- **Does `result.export_otel(...)` deliver metrics, traces and logs that a
  monitoring tool can use?**
- **What does data quality look like across a catalog of contracts, when every
  run carries its contract and domain?**

Nothing here is needed to use vowl. It is a test bench for the OTel exporter.
To see what `export_otel` sends without running a backend, start with the
[DQ Metrics notebook](../dq_metrics.ipynb) one folder up.

## Contents

- [What happens](#what-happens)
  - [The catalog](#the-catalog)
- [What you need](#what-you-need)
- [Quick start](#quick-start)
- [Make targets](#make-targets)
- [What runs](#what-runs)
- [Where the data is kept](#where-the-data-is-kept)
  - [Query the archive with SQL](#query-the-archive-with-sql)
  - [Use a real bucket](#use-a-real-bucket)
- [Read the dashboard](#read-the-dashboard)
  - [Filters](#filters)
  - [Catalog view](#catalog-view)
  - [Exact or approximate row numbers](#exact-or-approximate-row-numbers)
  - [Trends](#trends)
  - [Drill down into schemas and dimensions](#drill-down-into-schemas-and-dimensions)
  - [Per check tables](#per-check-tables)
  - [Traces and logs](#traces-and-logs)
- [Read a trace](#read-a-trace)
- [Read a log record](#read-a-log-record)
- [Send your own runs](#send-your-own-runs)
- [Example: HDB Resale Flat Prices Data Quality Monitoring](#example-hdb-resale-flat-prices-data-quality-monitoring)
  - [Validate one CSV at a time](#validate-one-csv-at-a-time)
  - [Validate all four CSVs in sequence](#validate-all-four-csvs-in-sequence)
  - [Data Quality Metrics](#data-quality-metrics)
  - [Data Quality Trends & Run History](#data-quality-trends--run-history)
  - [HDB Resale Flat Prices Data Quality Monitoring Architecture](#hdb-resale-flat-prices-data-quality-monitoring-architecture)
- [Troubleshooting](#troubleshooting)
- [Known limitation: check counts do not add up across runs](#known-limitation-check-counts-do-not-add-up-across-runs)
- [Change the dashboard](#change-the-dashboard)

![vowl DQ metrics dashboard](images/dashboard-overview.png)

## What happens

```mermaid
flowchart LR
    vowl["vowl<br/>export_otel(...)"] -->|"OTLP :4317 / :4318"| collector["OTel Collector<br/>(in memory only)"]
    subgraph hot["Monitoring stores (short-term)"]
        prometheus["Prometheus<br/>metrics"]
        tempo["Tempo<br/>traces"]
        loki["Loki<br/>logs"]
    end
    subgraph archive["Long-term archive (kept forever)"]
        s3[("S3 bucket<br/>vowl-otel-archive<br/>OTLP JSON")]
    end
    collector -->|metrics| prometheus
    collector -->|traces| tempo
    collector -->|logs| loki
    collector -->|"metrics, traces, logs"| s3
    vowl -->|validation result| postgres[(PostgreSQL)]
    hot --> grafana["Grafana dashboards"]
    postgres --> grafana
    s3 -->|SQL| duckdb["DuckDB<br/>query_archive.py"]
```

1. `make otel-add-vowl-runs` runs several rounds. Each round validates every
   contract in the catalog against a random sample of its data, and each
   validation calls `export_otel(...)` once. Later rounds sample more rows, so
   the numbers move between rounds.
2. vowl sends one OTLP batch per validation to the collector: metrics (pass
   rates, row and check counts, durations), one trace (a `vowl.validate` span
   with one `vowl.check` span per check) and one log record per failed or
   errored check.
3. Every batch carries the contract's attributes (`vowl.contract.name`,
   `vowl.contract.id`, `vowl.contract.version`, `vowl.domain` and more), taken
   from the contract file. That is what lets the dashboard group and filter the
   catalog.
4. The collector forwards each signal to its own monitoring store, and Grafana
   reads all three. It also writes a copy of every batch to an S3 bucket, the
   long-term archive, which you can query with SQL.

If a panel, a trace or a log is missing, the matching part of the exporter is
not working.

### The catalog

The contracts come from the repo's test data, so nothing extra is downloaded.

| Key       | Contract                                            | Domain | Schemas | Checks |
| --------- | --------------------------------------------------- | ------ | ------- | ------ |
| `payroll` | `tests/employee/employee_payroll_datacontract.yaml` | hr     | 2       | 77     |
| `org`     | `tests/relationships/org_datacontract.yaml`         | hr     | 1       | 11     |
| `retail`  | `tests/relationships/retail_datacontract.yaml`      | retail | 2       | 19     |
| `catalog` | `tests/relationships/catalog_datacontract.yaml`     | retail | 2       | 23     |

Each contract gets its own in-memory DuckDB connection, the same way separate
pipelines would each run their own validation. Use `--contracts` to send only
some of them.

On rounds 1, 3, 5 and so on, the `retail` contract's `orders` table arrives
without its `amount` column, as if an upstream change dropped it. Its three
`amount` checks end in `ERROR`, and an errored check may hide failed rows, so
that run's row numbers are marked approximate. On the other rounds they are
exact. This gives the dashboard's approximate markers something to show. Edit
`DRIFT` in `send_sample_runs.py` to change or remove it.

## What you need

- Docker, with Docker Compose
- The `[otel]` extra: `uv sync --extra otel` (or `make install-all` at the repo
  root)

## Quick start

Every `make` command on this page runs from this folder. From the repo root:

```bash
cd examples/6_dq_metrics/otel_stack
```

Then:

```bash
make otel-up
```

```bash
make otel-add-vowl-runs
```

The first command starts the stack and waits until every service is healthy.
The second sends 5 rounds about 2 seconds apart, each validating all four
contracts. Then open the dashboard at
<http://localhost:3000/d/vowl-dq>. There is no login.

Run `make help` to list every target.

## Make targets

| Target                    | What it does                                                                   |
| ------------------------- | ------------------------------------------------------------------------------ |
| `make otel-up`            | Start the stack                                                                |
| `make otel-add-vowl-runs` | Validate every catalog contract and export each run over OTLP                  |
| `make hdb-generate-data`  | Regenerate the four HDB resale flat prices CSVs                                |
| `make hdb-validate`       | Validate one HDB resale flat prices CSV (override with `CSV=path`)             |
| `make hdb-simulate`       | Generate missing HDB resale flat prices CSVs and validate all four             |
| `make otel-logs`          | Follow the collector's output, which prints everything received                |
| `make otel-down`          | Stop the stack and keep its data                                               |
| `make otel-query-archive` | Query the S3 archive with SQL (`SQL="SELECT ..."`)                             |
| `make otel-clean`         | Stop the stack and delete the monitoring data, keep PostgreSQL and the archive |
| `make otel-clean-all`     | Stop the stack and delete everything, including the archive                    |

## What runs

| Service                  | Role                                                          | Port                     |
| ------------------------ | ------------------------------------------------------------- | ------------------------ |
| OTel Collector (contrib) | Receives OTLP from vowl and forwards each signal to its store | 4317 (gRPC), 4318 (HTTP) |
| Prometheus               | Stores metrics                                                | <http://localhost:9090>  |
| Tempo                    | Stores traces                                                 | <http://localhost:3200>  |
| Loki                     | Stores logs                                                   | <http://localhost:3100>  |
| S3 archive (SeaweedFS)   | S3-compatible bucket that keeps every OTLP batch forever      | <http://localhost:8333>  |
| PostgreSQL               | Stores run snapshots and failed records                       | `127.0.0.1:55432`        |
| Grafana                  | Dashboard, with Prometheus, Tempo and Loki already connected  | <http://localhost:3000>  |

Data is kept in Docker volumes, so it survives `make otel-down`. See
[Where the data is kept](#where-the-data-is-kept).

Two collector settings matter:

- vowl sends counters and histograms as delta values. Prometheus only stores
  cumulative ones, so the `deltatocumulative` processor converts them.
- Each export gets a new `service.instance.id`. The collector drops it, so every
  run of one service lands on the same Prometheus series instead of a new
  series per run.

## Where the data is kept

There are two kinds of storage here, for two jobs:

- **Monitoring stores** (Prometheus, Tempo, Loki) power the dashboard. They are
  fast to query but are built to forget: Prometheus and Tempo drop data after
  30 days.
- **The long-term archive** is an S3 bucket. The collector writes every batch
  it receives there as OTLP JSON, partitioned by hour, and nothing expires it.
  It is the record of every run, and you can audit or rebuild history from it.

The collector itself does not store anything. It keeps data in memory only
while it forwards it. If a store is down, the collector retries for about 5
minutes and then drops the data. If the collector itself is down,
`export_otel` cannot send at all.

| Store      | Volume                      | Kept for                            | Set in                                                  |
| ---------- | --------------------------- | ----------------------------------- | ------------------------------------------------------- |
| Prometheus | `vowl-otel_prometheus-data` | 30 days                             | `--storage.tsdb.retention.time` in `docker-compose.yml` |
| Tempo      | `vowl-otel_tempo-data`      | 30 days (720h)                      | `compactor.compaction.block_retention` in `tempo.yaml`  |
| Loki       | `vowl-otel_loki-data`       | No limit set, but not meant to last | `limits_config.retention_period` in `loki.yaml`         |
| S3 archive | `vowl-otel_s3-data`         | Forever                             | `awss3/archive` exporter in `otel-collector.yaml`       |
| PostgreSQL | `vowl-otel_postgres-data`   | Until volume removal                | Validation snapshots, check details and failed records  |
| Grafana    | `vowl-otel_grafana-data`    | Forever                             | Holds Grafana's own state, not DQ data                  |

What removes data:

- `make otel-down`, a laptop restart or a Docker restart keeps everything.
- `make otel-clean` deletes the monitoring stores and Grafana, and keeps the
  archive. Use it to see that the archive outlives them.
- `make otel-clean-all`, `docker volume prune` or Docker Desktop's "Clean /
  Purge data" delete everything, the archive included.

### Query the archive with SQL

[`query_archive.py`](query_archive.py) reads the archived traces straight from
S3 with DuckDB. It needs only the S3 service: Prometheus, Tempo and Loki can be
empty.

```bash
make otel-query-archive
```

It prints runs per contract (count, first and last run, average check pass
rate) and the checks that failed most often. Pass your own query with `SQL`:

```bash
make otel-query-archive SQL="SELECT contract, check_name, rows_failed FROM checks WHERE status = 'FAILED'"
```

| View     | One row per       | Columns                                                                                                                                              |
| -------- | ----------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `runs`   | validation run    | `started_at`, `run_id`, `service`, `domain`, `contract`, `contract_version`, `checks_passed`, `checks_failed`, `check_pass_rate`, `trace_id`         |
| `checks` | check in a run    | `started_at`, `run_id`, `domain`, `contract`, `schema_name`, `target`, `check_name`, `dimension`, `status`, `rows_failed`, `rows_passed`, `trace_id` |
| `spans`  | span, unprocessed | `started_at`, `name`, `trace_id`, `res` (resource attributes) and `attr` (span attributes), both as maps                                             |

Metrics and logs are archived too, as `metrics_*.json` and `logs_*.json` next
to the traces. The views read only the traces, because every check span already
carries its status and row counts.

### Use a real bucket

The archive stands in for Amazon S3 or any S3-compatible store, such as MinIO.
To archive to a real bucket, edit the `awss3/archive` exporter in
`otel-collector.yaml`: set `s3_bucket` and `region`, remove `endpoint`,
`s3_force_path_style` and `disable_ssl`, and give the collector real
credentials. Then change the `CREATE SECRET` line in `query_archive.py` to
match.

Any engine that reads JSON from S3 can then query the archive, for example
Athena, Spark, Trino or Snowflake external tables.

## Read the dashboard

The screenshots come from 5 rounds of all four contracts. The dashboard reads
top to bottom, from the whole catalog down to single checks.

### Filters

The three pickers at the top filter every panel, including the Tempo and Loki
ones:

- **service.name** is the `service_name` you passed to `export_otel`.
- **domain** is the contract's `domain` field.
- **contract** is the contract's `name` field. Its list narrows to the
  contracts in the selected domains.

Here the dashboard is filtered to the `hr` domain, so only the payroll and org
contracts are left:

![Dashboard filtered to the hr domain](images/dashboard-filtered-hr.png)

### Catalog view

![Catalog tiles and contract scorecard](images/dashboard-catalog.png)

- **Contracts** is how many contracts sent at least one run in the time range.
- **Contracts with failing checks** counts contracts whose latest run had a
  check pass rate below 100%. Anything above 0 is red.
- **Catalog check pass rate** is passed checks divided by all checks, over the
  latest run of every contract. Big contracts weigh more than small ones.
- **Failed rows (latest runs)** adds up the rows that failed in every
  contract's latest run. Checks that are not attributable are not in it.
- **Row numbers** says whether the row numbers you are looking at can be
  trusted as they are. It shows **All exact** in green, or how many
  contracts' latest runs are approximate in amber.
- **Contract scorecard** has one row per contract, worst check pass rate
  first. Start here to decide which contract to look at. Pass rates show as a
  bar, and failed checks counts both FAILED and ERROR. **Row numbers** marks
  each contract's row pass rate and failed rows **Exact** or
  **≈ Approximate**.

The colours are muted on purpose. A pass rate is green at 99% or more, amber
at 90% or more and red below that. A count turns red above 0. In this data
every contract has some failing checks on purpose, so the failure tiles are
red. The payroll contract shows a row pass rate of 0% because its tables
have only 2 and 3 rows and every row fails at least one check. On tiny tables
the row pass rate swings hard, so read it with the row counts.

### Exact or approximate row numbers

Every row number on the dashboard, such as a row pass rate or a failed row
count, counts the table rows that failed at least one row-level check. Most of
the time vowl counts them exactly. Sometimes it cannot, for example when a
row-level check ended in `ERROR` and may hide failed rows, and then it marks
the number approximate. See [Approximate row counts](../../../docs/dq-metrics/understanding-metrics.md#approximate-row-counts) for every
cause.

The dashboard shows this in four places:

| Where                                              | What it shows                                             |
| -------------------------------------------------- | --------------------------------------------------------- |
| **Row numbers** tile                               | Whether any contract's latest row numbers are approximate |
| **Row numbers** column of the scorecard            | Which contract                                            |
| Amber dots on the schema and dimension row panels  | Which table or dimension, and in which runs               |
| **Approximate row numbers** table, near the bottom | Which check caused it and why                             |

The table sits with the traces and logs, since it is for digging in once the
tile or scorecard says a number is approximate.

Hover over the ⓘ next to a panel title for what its numbers count.

### Trends

![Check pass rate by contract and by domain](images/dashboard-trends.png)

- **Check pass rate by contract** is one line per contract, one point per run.
- **Check pass rate by domain** adds up the checks of every contract in a
  domain, so it is the domain-wide pass rate, not an average of contracts.

Each dot is a Prometheus sample, not a run. Prometheus repeats the last value
of a series for up to 5 minutes, so after the last run the line stays flat for
a while and then stops. Use `--sleep 20` or more if you want each round to show
as its own point.

### Drill down into schemas and dimensions

![Schema and dimension row pass rates](images/dashboard-drilldown.png)

- **Schema row pass rate** is one line per contract and schema.
- **Dimension row pass rate (worst contract)** is one line per data quality
  dimension. It shows the lowest value across the selected contracts, so one
  bad contract is not hidden by the good ones. Pick a single contract to see
  its own numbers.

In both, an amber dot over a line marks a point whose row numbers are
approximate. Here the `retail / orders` line gets dots on the rounds where
`amount` is missing. On the dimension panel a dot appears only when the lowest
value itself is approximate, so here it marks `completeness`, where
`retail / orders` ties for the lowest value.

### Per check tables

![Per check tables](images/dashboard-checks.png)

Both tables show the latest run of each contract. Each row is
`contract / schema / check (dimension)`.

- **Check row pass rate** lists checks from worst to best. A check below 100%
  failed at least one row.
- **Failed rows per check** lists checks by failed row count. Red numbers are the
  checks to fix.

### Traces and logs

![Traces and logs panels](images/dashboard-traces-logs.png)

- **Approximate row numbers: which checks and why** lists the checks behind
  every approximate run in the time range, with how many runs each one
  affected and when it was last seen. A check that ended in `ERROR` shows
  **ERROR, may hide failed rows**. For any other cause a **Reason** column
  appears with the check's `row.attribution_note`, such as
  `truncated by max_failed_rows`. When nothing is approximate, it says every
  row number is exact.
- **Saves** lists one `vowl.save` span per save, with its duration and how
  many files it wrote. Click a span ID to open it in its trace.
- **Validation runs** lists one `vowl.validate` trace per validation, filtered
  by the pickers. Click a trace ID to open it. Expand a row to see whether its
  row numbers are approximate (`row.approximate`) and how many checks were not
  attributable (`row.checks_not_attributable`).
- **Failed and errored checks** shows one log line per failing check, formatted
  as `[status] contract / schema / check: message`. Failed checks log at WARN
  and errored checks at ERROR.

## Read a trace

![A failed check span with its attributes and a failed row event](images/trace-failed-check.png)

A trace is one validation run. The root `vowl.validate` span covers the whole
run and carries the run totals (`check.count.passed`, `check.count.failed`,
`check.pass_rate`). Under it is one `vowl.check` span per check, in the order
they ran. The bar length is how long that check's query took.

Click a `vowl.check` span to see its attributes:

- `schema_name`, `target` and `check_name` identify the check. `target` is
  `<schema>.<column>`, or `<schema>` for a schema-level check, as in
  `check_results.csv`.
- `status` is the check result (PASSED, FAILED or ERROR). The span status stays
  `ok` for a FAILED check because the query itself ran fine.
- `row.count.failed`, `row.count.passed` and `row.pass_rate` are the check's
  attributed rows, the same as `vowl.check.row.count` and
  `vowl.check.row.pass_rate`. A check that is not attributable has none.
- `row.scalar_count.failed`, `row.scalar_count.passed` and
  `row.scalar_pass_rate` use the check's scalar count, the same as
  `vowl.check.row.scalar_count` and `vowl.check.row.scalar_pass_rate`. A check
  that returns one number instead of rows has none.
- `expected_value`, `actual_value` and `operator` explain why it failed.
- `query` is the SQL that ran.
- **Events** hold a sample of failed rows (`vowl.failed_row`), one event per
  row. `send_sample_runs.py` sends up to 3 per check through
  `max_failed_rows_sample=3`. This is off by default because it sends real
  cell values.

After the checks comes one `vowl.save` span per `result.save(...)` made before
`export_otel()`. Its bar is the real time the save took, and it carries
`outputs` and `file.count`. `send_sample_runs.py` saves each run's annotated
table and `dq_metrics.json` to a temporary folder first, so every trace has
one. The root span is extended to cover the save, so a run's duration in Tempo
includes it, while `vowl.run.duration` measures the validation only. See
[Save span](../../../docs/dq-metrics/otel-export.md#save-span-vowlsave).

![A trace with its checks and the save span at the end](images/trace-save.png)

Every check span has the same name, `vowl.check`, so you cannot tell checks
apart in the tree without opening them. To find the failed ones, search Tempo
in Grafana Explore with TraceQL:

```text
{ name = "vowl.check" && span.status = "FAILED" } | select(resource.vowl.contract.name, span.target, span.check_name, span.dimension, span.row.count.failed)
```

Set **Table Format** to **Spans** to get one row per failed check across all
runs and contracts. The contract attributes are resource attributes, so add
`&& resource.vowl.domain = "hr"` or `&& resource.vowl.contract.name = "..."` to
narrow it down:

![TraceQL search for failed checks](images/tempo-failed-checks.png)

## Read a log record

![A Loki log record opened to show its fields](images/loki-log-details.png)

In Grafana Explore, pick Loki and run:

```text
{service_name="vowl-local-smoke"} | vowl_contract_name="Retail Orders and Customers"
```

Click a line to open its fields. The message is the check's description, and
the fields repeat the check details (`check_name`, `status`,
`failed_rows_count`, `query`). `trace_id` and `span_id` link the record to its
`vowl.check` span, so the **Tempo** link next to `trace_id` opens the trace for
that check.

The contract attributes (`vowl_contract_name`, `vowl_domain` and so on) are
structured metadata, not index labels. Filter them after the stream selector
with `| vowl_domain="hr"`, as above. Putting them inside `{...}` returns
nothing.

## Send your own runs

`make otel-add-vowl-runs` runs [`send_sample_runs.py`](send_sample_runs.py).
Pass options through `ARGS`:

```bash
make otel-add-vowl-runs ARGS="--runs 10 --sleep 20 --protocol http/protobuf --service-name my-test"
```

| Option           | Default            | Meaning                                                                   |
| ---------------- | ------------------ | ------------------------------------------------------------------------- |
| `--runs`         | 5 (from Makefile)  | Number of rounds. Each round validates every selected contract            |
| `--contracts`    | `all`              | Comma-separated keys from the catalog table, for example `payroll,retail` |
| `--sleep`        | 2.0                | Seconds between rounds                                                    |
| `--protocol`     | `grpc`             | `grpc` (port 4317) or `http/protobuf` (4318)                              |
| `--service-name` | `vowl-local-smoke` | `service.name` shown in the dashboard                                     |

To send a run from your own code, point `export_otel` at the collector:

```python
result.export_otel(endpoint="http://localhost:4317", service_name="my-test")
```

In Prometheus the metric names use underscores and carry a unit suffix. For
example `vowl.schema.row.pass_rate` becomes `vowl_schema_row_pass_rate_ratio`
and `vowl.run.check.count` becomes `vowl_run_check_count_total`.

## Example: HDB Resale Flat Prices Data Quality Monitoring

From the repository root, start the shared stack with Docker running.

```sh
cd examples/6_dq_metrics/otel_stack
make otel-up
```

Run `make hdb-generate-data` if you need to create the CSVs. It writes four
synthetic datasets to the Git-ignored `../hdb_resale/data/` directory and overwrites
existing copies. Keep running the commands below from `otel_stack`.

### Validate one CSV at a time

```sh
make hdb-validate CSV=../hdb_resale/data/5k_65.csv
make hdb-validate CSV=../hdb_resale/data/10k_75.csv
make hdb-validate CSV=../hdb_resale/data/50k_85.csv
make hdb-validate CSV=../hdb_resale/data/200k_95.csv
```

Each command validates the entire CSV against the same contract and creates a
separate run with its own timestamp and run ID. `make hdb-validate` alone uses
`5k_65.csv`. [HDB resale flat prices data contract](../hdb_resale/hdb_resale_data_contract.yaml)

The filenames encode the dataset size and the target **record** pass rate.
`5k_65.csv` contains 5,000 synthetic records and targets a 65% record pass rate.
`10k_75.csv` contains 10,000 records and targets a 75% record pass rate. The
generator adds deliberate rule violations to the remaining records.

| CSV           | Synthetic records | Target record pass rate |
| ------------- | ----------------: | ----------------------: |
| `5k_65.csv`   |             5,000 |                     65% |
| `10k_75.csv`  |            10,000 |                     75% |
| `50k_85.csv`  |            50,000 |                     85% |
| `200k_95.csv` |           200,000 |                     95% |

### Validate all four CSVs in sequence

```sh
make hdb-simulate HDB_ARGS="--sleep 10"
```

`make hdb-simulate` creates missing CSVs, preserves existing ones, and validates
all four in order. The optional `--sleep 10` spaces the runs ten seconds apart.

Use `make otel-down` to stop the stack and keep the results. To start with a
fresh history, run `make otel-clean-all` followed by `make otel-up`.
**`otel-clean-all` deletes the PostgreSQL history, telemetry, Grafana state, and
S3 archive.** The input CSVs stay in `../hdb_resale/data/`.

### Data Quality Metrics

Select **Service** `hdb-dq`, **Contract** `HDB Resale Flat Prices`, and a
dataset. The validation-run filter lets you open the latest matching run or
choose a specific run. The overview shows record and rule statistics and
half-donut gauges for accuracy, completeness, conformity, and uniqueness.
[Open Data Quality Metrics](http://localhost:3000/d/hdb-dq)

![Data Quality Metrics showing record and rule statistics and dimension gauges for the 5,000-row HDB resale flat prices run](images/hdb-metrics-overview.png)

_Data Quality Metrics for the 5,000-record HDB resale flat prices dataset (`5k_65.csv`)._

Click a check in **Quality Rules Analysis** to open its details and browse up
to 1,000 failed records. The records table displays source columns such as
`month`, `town`, and `resale_price`. The 1,000-row limit applies to the table.

![Quality Rules Analysis for HDB resale flat prices and the Month check drill-down showing failed records in source columns](images/hdb-metrics-failed-records.png)

_The **Month** check in `5k_65.csv` reported 1,750 failed records. The table displays up to 1,000 of them._

### Data Quality Trends & Run History

Select **Service** `hdb-dq`, **Contract** `HDB Resale Flat Prices`, and
**Dataset** `All`. The four runs appear on one record pass rate line. The
dimension gauges show the latest run in the selected range, and the charts
below them show the corresponding history. Widen the time range if earlier
runs fall outside it. [Open Trends & Run History](http://localhost:3000/d/hdb-dq-trends)

![HDB resale flat prices trends showing record pass rates of 65, 75, 85, and 95 percent with record-level and rule-level dimension gauges](images/hdb-trends-overview.png)

_Record pass rates rise from 65% to 95% across the four HDB resale flat prices datasets. The gauges show the latest matching run._

Click a **Run ID** in **Run History** to open that run's snapshot in Data
Quality Metrics. The Tempo and Loki panels below the history show validation
traces and failed-check logs for the selected range.

![HDB resale flat prices Run History table with four validation runs, record counts, pass rates, and links to each run](images/hdb-trends-run-history.png)

_Run History lists the four HDB resale flat prices validations newest first. Each run ID links to that run's details._

### HDB Resale Flat Prices Data Quality Monitoring Architecture

1. `hdb_runs()` loads the HDB resale flat prices data contract and reads each
   CSV in full. `run_validation()` loads the data into DuckDB, calls
   `validate_data()` once per CSV, and calls `result.save()` to write local
   artifacts, including annotated tables and data quality metrics.
2. `write_run()` uses that result to write the run summary, dimension metrics,
   check details, and reported failed records to PostgreSQL in one transaction.
   Grafana queries PostgreSQL for the run timeline and failed-record drill-down.
3. `result.export_otel()` sends metrics, traces, and logs from the same result.
   Traces and logs carry the same run ID used in PostgreSQL. The OpenTelemetry
   Collector routes metrics to Prometheus, traces to Tempo, and logs to Loki,
   and copies all three signals to the S3-compatible archive.

[Validation runner](send_sample_runs.py) · [PostgreSQL writer](postgres_results.py)

![HDB Resale Flat Prices Data Quality Monitoring Architecture. The CSV and contract flow through DuckDB into PostgreSQL and the OpenTelemetry Collector. Grafana reads the stored results and telemetry.](images/hdb-validation-architecture.png)

_The same HDB resale flat prices validation result powers the PostgreSQL drill-down and the OpenTelemetry panels in Grafana._

| PostgreSQL table       | What it stores                                                      |
| ---------------------- | ------------------------------------------------------------------- |
| `dq_run_metrics`       | Run ID, timestamp, dataset, contract, record counts, and pass rates |
| `dq_dimension_metrics` | Record and rule totals and pass rates for each dimension            |
| `dq_check_details`     | Check identity, status, SQL, expected and actual values, and counts |
| `failed_rows`          | Reported failed records as JSONB, linked to a run and check         |

HDB resale flat prices validation sends record counts and check details through
OpenTelemetry. `max_failed_rows_sample=0` keeps failed-record samples out of
those signals. The failed-record values that VOWL returns are stored in
PostgreSQL. [PostgreSQL schema](postgres/init.sql)

## Troubleshooting

- **Nothing shows up.** Run `make otel-logs` while you send a run. The
  collector prints every metric, span and log record it receives. If it prints
  nothing, vowl did not reach it: check the endpoint and protocol.
- **Metrics show but traces or logs do not.** Check the collector output for
  export errors to Tempo or Loki.
- **The dashboard is empty but data arrived.** Widen the time range. The
  dashboard shows the last hour by default.

## Known limitation: check counts do not add up across runs

Each call to `export_otel` without your own provider starts a new stream of
data in the collector, so the collector cannot add one run's counts to the
last one's. In Prometheus, `vowl_*_check_count_total` holds the latest run's
counts, and `increase(...)` over several runs returns 0. The dashboard reads
the counts as "checks in the latest run" for this reason. The row counts and
pass rates are gauges and are not affected.

## Change the dashboard

The dashboard is the JSON file
[`grafana/dashboards/vowl-dq.json`](grafana/dashboards/vowl-dq.json). To change
it, edit the dashboard in Grafana, then use **Export > Export as JSON** and
save the result over that file. You can also edit the file directly. Grafana
reloads it within a few seconds.
