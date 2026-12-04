# Architecture

How a daily batch flows through the pipeline, and why each step is built the way it is. For the tables themselves, see the [data dictionary](data_dictionary.md).

## One run, step by step

`make run DATE=D` runs five commands in order. Each one reads what the previous one wrote, and `make` stops at the first that fails.

| # | Command | Reads | Writes |
|---|---|---|---|
| 1 | `jobs.init_db` | `sql/schema/*.sql` | Schemas and tables, if missing |
| 2 | `jobs.bronze_to_silver` | Bronze batches `D - lookback .. D + lookback` | Silver Parquet for event dates `D - lookback .. D`, quarantine Parquet for batch `D` |
| 3 | `jobs.load_silver` | Silver and quarantine Parquet | `silver.events` (event dates `D - lookback .. D`), `silver.rejected_events` (batch `D`) |
| 4 | `jobs.silver_to_gold` | All silver Parquet | `gold.*` for event dates `D - lookback .. D` |
| 5 | `quality.checks` | `silver.*`, `gold.*` | `quality.check_results` for `D`, an alert if a check fails |

`lookback` is `LOOKBACK_DAYS` (default 2).

```mermaid
sequenceDiagram
    participant B as Bronze (JSON)
    participant S as Silver (Parquet)
    participant PG as PostgreSQL
    participant Q as Quality checks
    participant W as Webhook
    B->>S: bronze_to_silver: validate, dedupe, type
    S->>PG: load_silver: staging table, then DELETE + INSERT
    S->>PG: silver_to_gold: aggregate, then DELETE + INSERT
    PG->>Q: checks on day D
    Q->>PG: quality.check_results
    Q-->>W: alert if a check failed
```

## Why a lookback window

An event happens on day `D` but can arrive in a later batch (bad network, phone offline). If each run only rebuilt day `D`, the late events of `D - 1` would never reach silver. So every run rebuilds the last `lookback + 1` event dates from all the batches that can contain them. Older days are complete and are left alone.

The run also reads the batches *after* `D`, when they exist. On a normal daily run they do not exist yet; on a backfill they do. Reading them makes the result the same whatever the order in which dates are processed.

## Why every write replaces, never appends

Every step replaces exactly the slice it is responsible for:

- Parquet: dynamic partition overwrite replaces only the partitions present in the new data.
- PostgreSQL: Spark writes to a `*_staging` table, then a single transaction deletes the old rows of the window and copies the new ones. A reader sees the old day or the new day, never half of it.
- Quality results: `DELETE` the day, then `INSERT`.

This makes every run **idempotent**: running a day twice gives the same warehouse. Retries after a crash and backfills are therefore safe. Verified on the sample data: re-running 2026-10-18 leaves the row counts and an MD5 hash of the gold tables unchanged.

## Why quality checks run on the warehouse

The checks query PostgreSQL rather than the Parquet files because the warehouse is what users read. A check that passes on Parquet but not on the warehouse (a failed load, say) would be useless. They are plain SQL, so each check can be read and re-run by hand in `psql`.

A failed **critical** check makes `quality.checks` exit with code 1: `make run-all` stops there, and any scheduler (cron, Airflow) sees the run as failed. A failed **warning** only alerts.

## Where things run

| Component | Where |
|---|---|
| PostgreSQL 18 | `postgres` service in `docker-compose.yml`, data in the `pgdata` volume |
| Spark, jobs, checks | `pipeline` service: Python 3.12, Java 17, the JDBC driver, `make`. Spark runs in local mode (`local[*]`): one process, one thread per core |
| Data files | `./data` on the host, mounted into the container |
| CI | GitHub Actions: Java, uv, a PostgreSQL service and the JDBC driver, so the full test suite runs on every pull request |
