CREATE TABLE dq_run_metrics (
    run_id text PRIMARY KEY,
    timestamp timestamptz NOT NULL,
    dataset text NOT NULL,
    service text NOT NULL,
    domain text NOT NULL,
    contract text NOT NULL,
    total_records bigint,
    valid_records bigint,
    failed_records bigint,
    record_pass_rate double precision,
    approximate boolean,
    total_rules bigint NOT NULL,
    passed_rules bigint NOT NULL,
    failed_rules bigint NOT NULL,
    rule_pass_rate double precision NOT NULL
);

CREATE TABLE dq_check_details (
    run_id text NOT NULL REFERENCES dq_run_metrics (run_id),
    check_id integer NOT NULL,
    check_name text NOT NULL,
    status text NOT NULL,
    dimension text NOT NULL,
    schema_name text,
    target text,
    description text,
    query text,
    expected_value text,
    actual_value text,
    failed_row_count bigint,
    PRIMARY KEY (run_id, check_id)
);

CREATE TABLE dq_dimension_metrics (
    run_id text NOT NULL REFERENCES dq_run_metrics (run_id),
    dimension text NOT NULL,
    failed_records bigint,
    total_records bigint,
    record_pass_rate double precision,
    approximate boolean,
    rules_passed bigint,
    rules_total bigint,
    rule_pass_rate double precision,
    PRIMARY KEY (run_id, dimension)
);

CREATE TABLE failed_rows (
    run_id text NOT NULL,
    check_id integer NOT NULL,
    record jsonb NOT NULL,
    FOREIGN KEY (run_id, check_id) REFERENCES dq_check_details (run_id, check_id)
);

CREATE INDEX dq_runs_by_timestamp ON dq_run_metrics (timestamp DESC);
CREATE INDEX dq_checks_by_run ON dq_check_details (run_id, check_name);
CREATE INDEX dq_failed_rows_by_run ON failed_rows (run_id, check_id);
