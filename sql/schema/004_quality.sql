-- Results of the data quality checks (see README, "Data quality checks").
-- One row per check and day: re-running the checks of a day replaces its
-- rows, like every other load. Kept for every day, so data quality can be
-- tracked over time.
CREATE TABLE IF NOT EXISTS quality.check_results (
    check_date DATE             NOT NULL,
    check_name TEXT             NOT NULL,
    severity   TEXT             NOT NULL CHECK (severity IN ('critical', 'warning')),
    passed     BOOLEAN          NOT NULL,
    -- The measured value: a row count or a rate. Null when there was
    -- nothing to measure (e.g. no rows that day).
    observed   DOUBLE PRECISION,
    -- What the check expected, in words, e.g. '<= 5.0% of the batch'.
    expected   TEXT             NOT NULL,
    checked_ts TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (check_date, check_name)
);
