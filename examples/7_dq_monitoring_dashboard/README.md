# HDB data quality monitoring dashboard

Run VOWL against synthetic Singapore HDB resale records and follow the results
from a Grafana overview to the individual records that failed a check. The
generator places several deliberate rule violations on the same records so you
can see how failed-record counts differ from counts of failed checks.

This example uses the VOWL checkout and its `otel` extra. The Makefile supplies
the PostgreSQL driver, SQLAlchemy, and pandas for the example.

## Run the example

Install [uv](https://docs.astral.sh/uv/) and start Docker with Compose. From the
VOWL repository root, run the following.

```sh
cd examples/7_dq_monitoring_dashboard
make up
make generate-data
make validate
```

`make generate-data` creates four synthetic HDB resale CSVs in `data/` and
overwrites any existing copies. Git ignores this directory because the files
can be recreated locally. If you already have the CSVs, you can skip this step
and validate them directly.

The first validation uses `data/5k_65.csv`. Open the
[overview](http://localhost:3000/d/hdb-dq) and select the dataset. Choose a check
in the quality rules table to see its result and up to 1,000 matching failed
records. The overview shows the most recent run for the selected filters and
time range. Each drill-down uses that run’s ID.

Run all four datasets with `make simulate`, which generates them if any are
missing. To control when each validation appears on the timeline, run the
commands below one at a time after generating the CSVs.

```sh
make validate CSV=data/5k_65.csv
make validate CSV=data/10k_75.csv
make validate CSV=data/50k_85.csv
make validate CSV=data/200k_95.csv
```

Open the [trends dashboard](http://localhost:3000/d/hdb-dq-trends) and set
**dataset (CSV)** to **All** to see the individual runs on the same timeline.
You can also open traces and failed-check logs there. The number after the
underscore in each filename is the generator’s target record pass rate.

| Dataset       | Records | Target record pass rate |
| ------------- | ------: | ----------------------: |
| `5k_65.csv`   |   5,000 |                     65% |
| `10k_75.csv`  |  10,000 |                     75% |
| `50k_85.csv`  |  50,000 |                     85% |
| `200k_95.csv` | 200,000 |                     95% |

By default, the runner stores failed records in PostgreSQL and exports metrics,
traces, and logs without sending failed-record cell values in telemetry. To include
sampled records in traces and logs, use
`make validate ARGS="--max-failed-rows-sample 5"`.

## Where the data goes

The runner validates each CSV against the HDB contract in DuckDB. It writes run
metrics, dimension metrics, check details, and per-check failed records to
PostgreSQL with the same run ID VOWL uses for telemetry. The Collector forwards
metrics to Prometheus, traces to Tempo, and logs to Loki. Grafana reads all four
backends.

Run `make down` to stop the containers and retain their data. To delete all
stored example data, run `docker compose down -v` from this folder. The stack
uses loopback ports `3000`, `3100`, `3200`, `4317`, `4318`, `5432`, and
`9090`. Stop [example 6's OpenTelemetry stack](../6_dq_metrics/otel_stack/README.md)
or other services on those ports before starting this one.

The screenshots show the standalone prototype. Panel names and layouts may
differ in this example.

- [Overview](screenshots/dq_monitoring_1.png)
- [Failed-record drill-down](screenshots/dq_monitoring_2.png)
- [Trends](screenshots/dq_monitoring_trends.png)
- [Traces and logs](screenshots/dq_monitoring_traces_logs.png)
