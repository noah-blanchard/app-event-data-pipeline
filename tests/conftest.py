"""Shared pytest fixtures."""

import shutil

import psycopg
import pytest
from psycopg import sql

from jobs import init_db
from jobs.common.db import connect, setting
from jobs.common.spark import get_spark

# Every table the pipeline writes to: emptied before each database test.
WAREHOUSE_TABLES = [
    "silver.events",
    "silver.rejected_events",
    "gold.daily_active_users",
    "gold.app_usage_daily",
    "gold.device_daily",
    "gold.country_daily",
    "quality.check_results",
]


@pytest.fixture(scope="session")
def spark():
    """One Spark session for the whole test run: starting the JVM takes seconds."""
    if shutil.which("java") is None:
        pytest.skip("Java not found: run the Spark tests in Docker")
    session = get_spark("tests")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def warehouse_db():
    """A fresh test database with the warehouse schema, next to the real one.

    Tests never touch the warehouse itself: they set POSTGRES_DB to
    <POSTGRES_DB>_test, which every job reads through jobs.common.db.
    Skipped when PostgreSQL is not reachable.
    """
    test_db = f"{setting('POSTGRES_DB')}_test"
    try:
        # CREATE DATABASE cannot run in a transaction: autocommit. It also
        # needs a connection to another database: the default "postgres".
        admin = psycopg.connect(
            host=setting("POSTGRES_HOST"),
            port=setting("POSTGRES_PORT"),
            user=setting("POSTGRES_USER"),
            password=setting("POSTGRES_PASSWORD"),
            dbname="postgres",
            autocommit=True,
            connect_timeout=3,
        )
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL not reachable: docker compose up -d postgres")
    with admin:
        name = sql.Identifier(test_db)
        # FORCE closes connections left open by an interrupted run.
        admin.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(name))
        admin.execute(sql.SQL("CREATE DATABASE {}").format(name))

    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("POSTGRES_DB", test_db)
        init_db.main()
        yield test_db


@pytest.fixture
def db(warehouse_db):
    """A connection to the empty test warehouse, in autocommit mode so that
    every statement of the test is visible to the code under test."""
    with connect() as conn:
        conn.autocommit = True
        tables = sql.SQL(", ").join(
            sql.Identifier(*t.split(".")) for t in WAREHOUSE_TABLES
        )
        # TRUNCATE on a partitioned table also empties its partitions.
        conn.execute(sql.SQL("TRUNCATE {}").format(tables))
        yield conn
