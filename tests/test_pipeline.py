"""End-to-end test: generate a few small batches, run every step of the
pipeline on them and check that the layers agree. Needs Java, PostgreSQL and
the JDBC driver: it runs in Docker (and in CI), and is skipped elsewhere."""

import os
from datetime import date, timedelta

import pytest

from generator import generate_events
from jobs import bronze_to_silver, load_silver, silver_to_gold
from quality.checks import load_rules, run_checks

START = date(2026, 10, 14)
DAYS = 3
LOOKBACK_DAYS = 2


@pytest.fixture
def pipeline(spark, db, tmp_path, monkeypatch):
    """Run the pipeline on DAYS batches; returns a function that re-runs a day."""
    if not os.environ.get("POSTGRES_JDBC_JAR"):
        pytest.skip("No PostgreSQL JDBC driver: run the end-to-end test in Docker")
    # Write every layer under tmp_path, never into the real data/ folder.
    # Changing the current folder would not be enough: it only changes it for
    # Python, while Spark resolves relative paths in the JVM, from the folder
    # it was started in. Absolute paths mean the same thing to both.
    data = tmp_path / "data"
    monkeypatch.setattr(generate_events, "BRONZE_DIR", data / "bronze")
    monkeypatch.setattr(bronze_to_silver, "BRONZE_DIR", str(data / "bronze"))
    for module in (bronze_to_silver, load_silver, silver_to_gold):
        monkeypatch.setattr(module, "SILVER_DIR", str(data / "silver"))
    for module in (bronze_to_silver, load_silver):
        monkeypatch.setattr(module, "QUARANTINE_DIR", str(data / "quarantine"))
    # A small volume keeps the test fast; the logic is the same.
    monkeypatch.setattr(generate_events, "EVENTS_PER_DAY", 2_000)
    monkeypatch.setattr(generate_events, "NUM_USERS", 300)

    users = generate_events.make_users(generate_events.random.Random("users"))
    batches = [START + timedelta(days=offset) for offset in range(DAYS)]
    for batch_date in batches:
        events = generate_events.build_batch(batch_date, users)
        generate_events.write_jsonl(events, generate_events.partition_path(batch_date))

    def run_day(day: date) -> None:
        bronze_to_silver.run(spark, day, LOOKBACK_DAYS)
        load_silver.load_events(spark, day, LOOKBACK_DAYS)
        load_silver.load_rejected(spark, day)
        silver_to_gold.run(spark, day, LOOKBACK_DAYS)

    for day in batches:
        run_day(day)
    return run_day


def warehouse_totals(db) -> tuple:
    """Row counts and a fingerprint of every table the pipeline writes."""
    return db.execute(
        """
        SELECT
            (SELECT count(*) FROM silver.events),
            (SELECT count(*) FROM silver.rejected_events),
            (SELECT sum(dau) FROM gold.daily_active_users),
            (SELECT sum(sessions) FROM gold.app_usage_daily),
            (SELECT sum(crash_count) FROM gold.device_daily),
            (SELECT sum(active_users) FROM gold.country_daily)
        """
    ).fetchone()


def test_layers_reconcile(pipeline, spark, db):
    last_day = START + timedelta(days=DAYS - 1)

    # PostgreSQL holds exactly what is in the Parquet files.
    parquet_rows = spark.read.parquet(silver_to_gold.SILVER_DIR).count()
    (silver_rows,) = db.execute("SELECT count(*) FROM silver.events").fetchone()
    assert silver_rows == parquet_rows > 0

    # Gold is a faithful summary of silver, day by day.
    mismatches = db.execute(
        """
        SELECT g.event_date
        FROM gold.daily_active_users g
        JOIN (
            SELECT event_date, count(DISTINCT user_id) AS dau
            FROM silver.events GROUP BY event_date
        ) s USING (event_date)
        WHERE g.dau <> s.dau
        """
    ).fetchall()
    assert mismatches == []

    # Every critical quality check passes on generated data.
    results = run_checks(db, last_day, LOOKBACK_DAYS, load_rules())
    failed = [r.name for r in results if r.severity == "critical" and not r.passed]
    assert failed == []


def test_rerunning_a_day_changes_nothing(pipeline, db):
    before = warehouse_totals(db)
    pipeline(START + timedelta(days=1))
    assert warehouse_totals(db) == before
