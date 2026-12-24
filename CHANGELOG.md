# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed (Breaking)
- **`result.passed` is `False` when any check ends in `ERROR`.** It used to count only `FAILED` checks, so a run where every check errored (bad SQL, an unsupported check, a lost connection) looked like a clean run. To keep the old behaviour, gate on `result.status != "FAILED"`. See [Results](docs/results.md).
- **`show_failed_checks()` lists checks that ended in `ERROR`** under "Errored Checks", and no longer prints "All checks passed!" when a check errored.

### Added
- **`result.status`** returns `PASSED`, `FAILED` or `ERROR` for the run. `FAILED` outranks `ERROR`, the same rule as the per-schema status in the DQ metrics.

## [0.0.7] - 2026-10-14

This release adds **DQ metrics** and **OpenTelemetry export**, so you can track how many rows pass your checks over time and send the results to your monitoring stack. `save()` now takes `outputs=[...]` to choose which files to write, and can write straight to cloud storage. Several outputs were renamed or reshaped along the way, so read **Changed (Breaking)** before upgrading.

### Changed (Breaking)
- **`save()` takes `outputs=[...]` instead of `output_mode`**, and by default writes every output except `"failed_query_outputs"`. Pass `outputs=["consolidated_query_outputs"]` to keep the 0.0.6 default. See [Outputs](docs/results.md#outputs).
- **`ValidationConfig` has a new `outputs` field before `output_mode`.** Pass `output_mode` by keyword, as a fifth positional argument now raises `TypeError`.
- **Output keys and file names include the column**, so checks with the same name on different columns no longer overwrite each other. See [Per-check files](docs/results.md#per-check-files).
- **`get_output_dfs()` returns only `FAILED` checks**, plus checks that passed within their threshold when `fetch_tolerated_rows=True`. Use `get_output_dfs(scope="all")` for the rows of every row-level check, with a `status` column. See [Failed rows per check](docs/results.md#failed-rows-per-check).
- **The grouped failed-rows CSVs hold one file per table set**, instead of splitting by the columns each check returns. See [Consolidated files](docs/results.md#consolidated-files).
- **`print_summary()` and summary.json no longer show passed rows or table totals**, which could be approximate. `failed_rows` is renamed `failed_rows_approximate` and `total_rows_by_schema` is removed. Use `result.get_dq_metrics_df()` for counts that count each row once. Its `approximate` column flags any that can't be exact. See [Row counts](docs/results.md#row-counts).
- **`check_results.csv` gains a `severity` column** when a check sets one, and a `dimension` column.
- **Check names changed**, so update any dashboards, filters or alerts that use them:
  - Composite primary keys are checked as one key, named `<schema>_<col1>_<col2>_primary_key_check` with the columns in `primaryKeyPosition` order. See [Composite Primary Keys](docs/contracts.md#composite-primary-keys).
  - Foreign key checks name both ends, for example `orders_customer_id_to_customers_customer_id_foreign_key_check`. See [Relationships (Foreign Keys)](docs/contracts.md#relationships-foreign-keys).
  - Check names you write (`name` or `id`) must be unique on each column and schema, and must not match a name vowl generates there. Schema names must be unique. A clash raises `ValueError` when the contract loads. Unnamed checks that would get the same name are numbered `_2`, `_3` and so on. See [Check names](docs/contracts.md#check-names).
- **Checks whose counted rows aren't the bad ones are no longer row-level.** For example, `mustBeGreaterThan` counts rows that must reach a minimum, so those rows are good. Their rows are left out of the failed-row outputs and DQ metrics. Their verdict is unchanged. See [Check result types](docs/design-considerations/checks/check-results.md#counted-checks).
- **`rowCount` behaves like a SQL `COUNT(*)` check.** With an upper limit it is row-level, and a failing check reports the table's row count as `failed_rows_count` (0 in 0.0.6). Its verdict is unchanged.

### Added
- **DQ metrics**: how many rows of each table passed or failed, at check, dimension, schema and run level. Get them with `result.get_dq_metrics()`, `result.get_dq_metrics_df()` or `save(outputs=[..., "dq_metrics"])`. Each check is identified by `schema_name`, `target` and `check_name`, as in `check_results.csv`. See [Understanding DQ Metrics](docs/dq-metrics/understanding-metrics.md).
- **OpenTelemetry export**: `result.export_otel()` sends a run's results as OTLP metrics, traces and logs. Install with `pip install "vowl[otel]"` (Python 3.14 needs `opentelemetry-exporter-otlp` 1.28 or later). `examples/6_dq_metrics/otel_stack/` has a local Grafana stack with a DQ dashboard. See [Exporting to OpenTelemetry](docs/dq-metrics/otel-export.md).
- **Saving to cloud storage**: `save()` accepts an `s3://`, `gs://`, `abfs://` or `hdfs://` URI, or a `pyarrow.fs.FileSystem`. See [Cloud storage](docs/results.md#cloud-storage).
- **Tolerated rows**: `ValidationConfig(fetch_tolerated_rows=True)` also fetches the failed rows of checks that passed within their threshold. See [Tolerated rows](docs/design-considerations/checks/check-results.md#tolerated-rows).
- Per-check row files, `get_output_dfs(scope="all")`, a `saved_outputs` list in summary.json, and `ValidationConfig(outputs=[...])` to set the default for `save()`. See [Saving results](docs/results.md#saving-results).
- `get_check_results_df()` has a `dimension` column.
- Optional adapter hooks, `run_arrow_query()` and `get_column_types()`, let custom adapters count rows inside their data source.

### Changed
- **Annotated output loads every table into memory.** DQ metrics count rows inside the data source, but when a check can't be counted there, vowl downloads its table and counts the rows on your machine. A default `save()` writes the annotated table, so it downloads every table unless you pass `outputs=`. See [What each method costs](docs/results.md#what-each-method-costs) before using these on large tables.
- **More cross-table checks run inside the database**, including with filter conditions or a shared `PooledAdapter`, and schemas sharing one `PooledAdapter` run in parallel up to `max_concurrency`. See [Copying tables into memory](docs/design-considerations/cross-table/how-it-works.md#copying-tables-into-memory).
- On SQL Server, BigQuery and Trino, a row value `IN` subquery in a check's `WHERE` or `HAVING` is rewritten to `EXISTS`, which those engines accept.
- The 0.0.5 deprecation of `get_consolidated_output_dfs()` and `"consolidated_query_outputs"` is withdrawn, as they are the cheapest choice for large tables.
- `get_annotated_output()` warns instead of raising `ValueError` when `max_failed_rows` cuts a check short, and can merge more checks, including `COUNT(DISTINCT x)` checks and checks that return only a unique primary key.
- Clearer messages when an adapter is the wrong type or a table can't be downloaded.

### Deprecated
These still work. Each warns as noted.
- `output_mode` in `save()` and `ValidationConfig`. Use `outputs=` instead (`FutureWarning`). See [output_mode](docs/results.md#deprecated-output_mode).
- `vowl.config.OutputMode`. Use `SaveOutput` with `outputs=` instead. It is kept as an alias and does not warn.
- `SQLCheckReference.get_failed_rows_query()` is renamed `get_row_query()`. Subclasses overriding the old name are still used (`FutureWarning`).
- `ValidationResult.save_dataframe()`. Write the frame with its own library instead (`DeprecationWarning`).
- `ValidationConfig(enable_additional_schema_statistics=...)` and `ValidationConfig(max_rows_for_statistics=...)` have no effect (`DeprecationWarning`).

### Fixed
- **Checks and contracts**: a SQL check with a syntax error ends as `ERROR` instead of stopping the run. Quality rules with no `type` no longer crash: a `metric` rule runs as a library check, and an ODCS v3.0.2 `rule:` ends as `ERROR` naming the rule. SQL checks can join a lookup table the contract doesn't declare. Checks that alias their count, such as `SELECT COUNT(*) AS n`, get a row query, and `COUNT(col)` row queries leave out NULLs. Unsupported nested checks and checks with no executor or adapter report the right schema and column.
- **Adapters**: `validate_data` accepts a `PooledAdapter` or custom `BaseAdapter` directly. `PooledAdapter.get_total_rows` uses its own pooled connection, so it no longer shares one with other threads, for example on DuckDB. External references next to a contract loaded from `s3://` resolve.
- **`max_failed_rows` cap**: works on SQL Server, Oracle and other dialects that use `TOP` or `FETCH` instead of `LIMIT`, including ordered `UNION`s, and is no longer skipped when a column name contains `limit`.
- **Annotated output and failed rows**: correct handling of NaN, `-0.0`, nested types, nanosecond timestamps, large unsigned integers and mixed column types. An empty failed-rows result keeps its columns. The grouped failed-rows CSVs no longer list the passing rows of checks such as `mustBeGreaterThan`.
- **File names**: `save()` shortens names over about 230 bytes instead of failing, adds `_2` instead of overwriting when two names clean to the same file (or a table is named `check_results`), and keeps non-ASCII letters, so `客户` and `café` stay as written. See [Consolidated files](docs/results.md#consolidated-files).

### Docs
- Regrouped the guides into Results, Run settings, DQ metrics and a new Design Considerations tab. The old Design Considerations page redirects to the new pages.
- New example notebooks: `examples/5_results/results_tour.ipynb` and `examples/6_dq_metrics/dq_metrics.ipynb`.

### Dependencies
- `sqlglot` now needs `>=30.14,<30.18`. 30.14 adds an expression type vowl uses, and 30.18 breaks checks run through ibis until [ibis-project/ibis#12104](https://github.com/ibis-project/ibis/pull/12104) ships. The lock file moves `sqlglot` from 30.2.0 to 30.17.0.
- New optional `otel` extra, also included in `all`.
- The source distribution holds only the package source, `pyproject.toml`, README, CHANGELOG and license files.
- Bumped `urllib3` from 2.7.0 to 2.8.0 (#64), `tornado` from 6.5.8 to 6.5.9 (#65) and `datamodel-code-generator` from 0.64.0 to 0.81.0 (#68).

## [0.0.6] - 2026-09-21

### Added
- **ODCS v3.2.0 support**: the official v3.2.0 JSON schema is bundled and registered as the newest supported apiVersion. v3.2.0 is a strict additive superset of v3.1.0 (the DataQuality definition is unchanged), so contracts declaring `apiVersion` v3.2.0 validate and run with no engine changes. Adds coverage for 3.2-only fields (`context`, `synonyms`, `deprecated`, `enum`, `semanticType`, and the new `vector` logicalType) (#60).
- **Enum value-set auto-check**: any property declaring `enum` (the first-class property field introduced in ODCS v3.2.0) now generates a "value must be in the allowed set" check. Non-NULL values outside the allowed set are counted (NULLs stay with the required check), and allowed values are built as SQL literals rather than interpolated (#61).
- **Relationships / foreignKey auto-checks**: ODCS `relationships` (type `foreignKey`, available since ODCS v3.1.0) now generate executed referential-integrity checks at property and schema level, as `NOT EXISTS` anti-joins. Composite and self-referential keys, MATCH SIMPLE null semantics, and shorthand / fully-qualified / external-file reference resolution are supported. Failed rows project the referencing table's columns so they merge onto its annotated output, and an unresolvable reference surfaces as a per-check `ERROR` (carrying the reason) rather than aborting the whole run. External FK targets are recognised as valid adapter keys, so registering the adapter for a cross-file target no longer warns spuriously (#61).
- **Native array-type auto-checks**: array properties (`logicalType: array`, available since ODCS v3.1.0) now generate cardinality checks (`minItems` / `maxItems` / `uniqueItems`) and element validation from the `items` sub-schema (element type, options, and enum). NULL arrays are skipped, and non-array properties carrying array keys degrade to an unsupported check (#61).

### Docs
- Completed the README and `SECURITY.md` governance sections (#57).
- Updated the security acknowledgement target to 5 working days (#58).

### Security
- Closed SQL replacement-scan and DNS-rebinding SSRF gaps in contract and reference resolution (#59).
- Remediated verified security scanner findings (#55).

### Dependencies
- `build` and `twine` are locked in a `release` dependency group, fixing `make release-check` and the publish job (#63).
- Bumped `tornado` from 6.5.7 to 6.5.8 (#53).
- Bumped `pymdown-extensions` (#52).
- Bumped `cryptography` (#51).
- Bumped `setuptools` from 82.0.1 to 83.0.0 (#49).
- Bumped `pillow` from 12.2.0 to 12.3.0 (#48).
- Bumped the `uv` dependency group with 2 updates (#50).

## [0.0.5] - 2026-07-17

### Added
- **Cross-table merge for annotated output**: referential checks that use a subquery projection now merge onto their anchor table instead of becoming a residue, giving you a single consolidated view across tables (#45).
- **SQL check execution design doc** (`docs/design-considerations.md`): covers the two-query model (scalar + failed-rows), automatic `COUNT(*)` ↔ `SELECT *` derivation, sqlglot-powered rewriting, and how query shape affects annotated output mergeability (#46).
- Restructured example notebooks into three focused, self-contained tutorials: core tutorial, multiple sources, and real databases (#45).
### Deprecated
- `get_consolidated_output_dfs()` and `output_mode="failed_rows"` / `"both"` now emit a `DeprecationWarning`. Use `get_annotated_output()` / `output_mode="annotated"` instead — pass `output_mode` explicitly to pin behaviour.

### Fixed
- Fixed flaky parallel SQLite test caused by `check_same_thread=True` default; pooled SQLite connections now use thread-safe mode (#44).

## [0.0.4] - 2026-07-06

### Fixed
- vowl now works with Spark Connect, including on Databricks. Previously, validating a Spark Connect DataFrame failed outright; now it's detected and runs as expected. Installing with `pip install vowl[spark]` gives you Spark Connect out of the box (this raises the minimum PySpark to `3.4.0`), and a new `spark-classic` option keeps support for older setups (PySpark `3.0.0`+) (#39, #40).
- Fixed Spark Connect / Databricks validation returning an error on every check (on PySpark 4.x). Checks now run and return real pass/fail results (#41).
- Fixed a crash when generating a report for an empty table; it now shows `N/A` instead (#41).
- Generated SQL now uses the correct syntax for your database (e.g. Databricks), both for the checks that run and for the SQL shown when a check fails (#41).
- Fixed installing vowl from source failing on older environments such as Databricks clusters, caused by how the license was declared requiring newer build tools (#41).

## [0.0.3] - 2026-06-29

### ✨ Annotated table output

This release introduces **annotated table output**: failed-row results can now be merged back into a single consolidated, annotated view of your source data, making it far easier to see *which* rows failed and *why* in context.

### Added
- **Annotated table output**: merge per-check failed rows into a consolidated, annotated copy of the source table. See the [Annotated Output](https://github.com/govtech-data-practice/vowl/blob/main/README.md#annotated-output) section in the README and the [usage patterns notebook](https://github.com/govtech-data-practice/vowl/blob/main/examples/vowl_usage_patterns_demo.ipynb) for usage (#35).
- **Pooled adapter** for concurrent query execution. The pooled adapter maintains a connection pool so multiple checks can run in parallel against a backend, with new tests covering concurrency and multi-source parallel execution (#32).
- Unique, primaryKey, and duplicateValues checks are now mergeable into the annotated output. Previously these auto-generated checks landed in `residues`; they now emit full participating rows that fold into the consolidated table (#36).
- **Preset-driven `check_info` column** on annotated output: a JSON array of objects (one per failing check) selectable via `names` (default), `summary`, or `full` presets, exposing each check's `dimension`, `tags`, and `target` per row. Set it on `ValidationConfig.annotated_check_info` or per call (`get_annotated_output(check_info=...)` / `save(check_info=...)`). Residues are now emitted one entry per non-mergeable check, carrying the same `check_info` column (#37).
- Security CI/CD pipeline for GitHub Actions, complementing existing security measures (#29).
- `SECURITY.md` security policy (#30).

### Changed
- Auto-generated unique, primaryKey, and duplicateValues checks now count *participating rows* (rather than duplicate groups), so `actual_value` / `failed_rows_count` match the annotated row count. The PASS/FAIL verdict is unchanged. The percent-unit `duplicateValues` variant remains non-mergeable as its result is a ratio (#36).

### Fixed
- Percent-unit library checks (`unit: "percent"`, e.g. `nullValues`, `missingValues`, `invalidValues`, `duplicateValues`) generated invalid SQL (aliased scalar subqueries) and came back as `ERROR` instead of a real pass/fail verdict. They now render valid SQL and return a correct ratio-based verdict, guarded by SQL re-parse and end-to-end DuckDB tests (#37).

### Dependencies
- Bumped `cryptography` (#34).
- Bumped `tornado` from 6.5.6 to 6.5.7 (#33) and from 6.5.5 to 6.5.6 (#31).
- Bumped `urllib3` from 2.6.3 to 2.7.0 (#27).
- Bumped the `uv` dependency group with 2 updates (#28).

## [0.0.2] - 2026-04-27

### 🎉 vowl is now an official ODCS vendor!

We're thrilled to announce that **vowl** has been recognised as an official [Open Data Contract Standard (ODCS)](https://bitol.io/open-data-contract-standard/) vendor. This is a proud milestone for the project and a testament to the community's commitment to open, interoperable data contracts.

### Fixed
- Getting outputs no longer crashes when a contract contains a list-valued `mustBe` field (#23).
- Broken link on the Known Issues documentation page (#19).
- Git link sanitisation issue in documentation (#15).

### Changed (Breaking)
- Check metadata now uses `check_definition` and `contract_definition` (#21, #26). This replaces several top-level metadata fields:
  - **Renamed fields:** `schema` → `schema_name`, `rule` → `rendered_implementation`.
  - **Removed from top-level:** `dimension`, `type`, `description`, `severity`, `unit` — these are no longer top-level keys in `CheckResultMetadata`.
  - **`check_definition`** carries the resolved/generated check definition dict. Auto-generated checks are tagged with `vowl_generated_check`.
  - **`contract_definition`** carries the raw ODCS contract content at the check's JSONPath.
  - **Output DataFrame:** `get_check_results_df()` no longer flattens definitions into top-level columns. Pass `include_check_definition=True` and/or `include_contract_definition=True` to include them as JSON-serialised columns. `save()` accepts the same keyword arguments.
  - Code that accesses `metadata["schema"]`, `metadata["rule"]`, `metadata["unit"]`, etc. must be updated to use the new key names or read from `metadata["check_definition"]` / `metadata["contract_definition"]`.

### Added
- Logical type `options.format` validation — contracts can now specify format constraints (e.g. date formats) on logical types, and vowl will auto-generate format checks. See the [Format Checks](https://govtech-data-practice.github.io/vowl/contracts/#format-checks) docs for details (#25).
- DuckDB attach example demonstrating cross-database validation (#18).
- Open Graph and SEO metadata for the documentation site (#14).
- Google site verification meta tag (#12).
- Updated Jupyter notebook examples (#16).
- README badge and data contract example link (#13, #22).

### Dependencies
- Bumped `pytest` from 9.0.2 to 9.0.3 (#20).
- Bumped `cryptography` (#17).
- Updated Python Docker tag to 3.14.3 (#11).

## [0.0.1] - 2026-04-02

### 🎉 Celebrating Open Source

Initial public release of **vowl**.

**Background:**

- vowl originated as an internal tool for demonstrating data contracts within our prototyping workflows. Over time, we recognised its potential value to the wider international community.
- With that in mind, we refined the library and published it as open source.
- As the project is still in its early stages, there may be rough edges and bugs. We appreciate your patience and warmly welcome contributions to help improve vowl for everyone.

### Added
- Core SQL-powered data quality validation engine backed by Ibis and DuckDB.
- Contract-based validation with YAML/JSON schema definitions.
- Adapters for pandas, Spark, and database backends (DuckDB attach).
- CTE wrapper for robust query transformation and complex query support.
- Multi-table and multi-source materialisation support.
- Export results as Arrow tables.
- Jupyter notebook examples and demo outputs.
- MkDocs documentation site (architecture, contracts, usage patterns).
- MIT license.
- GitHub Actions CI for testing, linting, and PyPI publishing.
- `THIRD_PARTY_NOTICES` and `LICENSE_AUDIT_REPORT.md`.
- `CONTRIBUTING.md` with development setup and release workflow.

[Unreleased]: https://github.com/govtech-data-practice/vowl/compare/v0.0.7...HEAD
[0.0.7]: https://github.com/govtech-data-practice/vowl/compare/v0.0.6...v0.0.7
[0.0.6]: https://github.com/govtech-data-practice/vowl/compare/v0.0.5...v0.0.6
[0.0.5]: https://github.com/govtech-data-practice/vowl/compare/v0.0.4...v0.0.5
[0.0.4]: https://github.com/govtech-data-practice/vowl/compare/v0.0.3...v0.0.4
[0.0.3]: https://github.com/govtech-data-practice/vowl/compare/v0.0.2...v0.0.3
[0.0.2]: https://github.com/govtech-data-practice/vowl/compare/v0.0.1...v0.0.2
[0.0.1]: https://github.com/govtech-data-practice/vowl/releases/tag/v0.0.1
