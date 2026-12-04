"""Data quality checks on one loaded day: run them, store the results in
quality.check_results and alert on failures."""

import statistics
import sys
import tomllib
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any, LiteralString

import psycopg
from psycopg import sql

from jobs.common.cli import parse_run_args
from jobs.common.db import connect
from quality.alerting import format_alert, send_alert

RULES_PATH = Path(__file__).with_name("rules.toml")


@dataclass(frozen=True)
class CheckResult:
    name: str
    severity: str
    passed: bool
    # A row count, or a share between 0 and 1 when is_rate is true.
    observed: float | None
    expected: str
    is_rate: bool = False

    def describe(self) -> str:
        """One line for the logs and the alerts."""
        if self.observed is None:
            observed = "n/a"
        elif self.is_rate:
            observed = f"{self.observed:.2%}"
        else:
            observed = f"{self.observed:,.0f}"
        return f"observed={observed}  expected={self.expected}"


def load_rules(path: Path = RULES_PATH) -> dict[str, dict[str, Any]]:
    with path.open("rb") as f:
        return tomllib.load(f)


def fetch_one(
    conn: psycopg.Connection, query: LiteralString | sql.Composed, params: Any
) -> tuple:
    """The single row returned by query (an aggregate always returns one)."""
    row = conn.execute(query, params).fetchone()
    assert row is not None
    return row


def scalar(conn: psycopg.Connection, query: LiteralString, params: Any) -> Any:
    """The single value returned by query."""
    return fetch_one(conn, query, params)[0]


def day_rows(conn: psycopg.Connection, day: date) -> int:
    return scalar(
        conn, "SELECT count(*) FROM silver.events WHERE event_date = %s", (day,)
    )


def freshness(conn: psycopg.Connection, day: date, rule: dict) -> CheckResult:
    """The partition of the day exists and is not empty."""
    rows = day_rows(conn, day)
    return CheckResult("freshness", rule["severity"], rows > 0, rows, "> 0 rows")


def volume_anomaly(conn: psycopg.Connection, day: date, rule: dict) -> CheckResult:
    """Row count within ±tolerance of the median of the previous days.

    The median, not the average: one incomplete or exceptional day in the
    history (e.g. the first loaded day, which only holds late events) would
    pull an average far away, and raise false alerts for a week.
    """
    rows = day_rows(conn, day)
    history = conn.execute(
        """
        SELECT count(*) FROM silver.events
        WHERE event_date BETWEEN %s AND %s
        GROUP BY event_date
        """,
        (day - timedelta(days=rule["trailing_days"]), day - timedelta(days=1)),
    ).fetchall()
    counts = [n for (n,) in history]
    if len(counts) < rule["min_history_days"]:
        expected = f"skipped: {len(counts)} of {rule['min_history_days']} history days"
        return CheckResult("volume_anomaly", rule["severity"], True, rows, expected)

    median = statistics.median(counts)
    tolerance = rule["tolerance"]
    passed = median * (1 - tolerance) <= rows <= median * (1 + tolerance)
    expected = (
        f"{median:,.0f} ± {tolerance:.0%} (trailing {rule['trailing_days']}-day median)"
    )
    return CheckResult("volume_anomaly", rule["severity"], passed, rows, expected)


def null_rate(conn: psycopg.Connection, day: date, rule: dict) -> CheckResult:
    """Share of nulls in each listed column below max_rate. Reports the worst."""
    columns = rule["columns"]
    # count(*) FILTER (WHERE ...) counts the matching rows in the same scan.
    null_counts = sql.SQL(", ").join(
        sql.SQL("count(*) FILTER (WHERE {} IS NULL)").format(sql.Identifier(c))
        for c in columns
    )
    total, *nulls = fetch_one(
        conn,
        sql.SQL("SELECT count(*), {} FROM silver.events WHERE event_date = %s").format(
            null_counts
        ),
        (day,),
    )
    # No rows: nothing to measure, freshness already reports it.
    worst = max(n / total for n in nulls) if total else None
    passed = worst is None or worst <= rule["max_rate"]
    expected = f"<= {rule['max_rate']:.1%} nulls in {', '.join(columns)}"
    return CheckResult("null_rate", rule["severity"], passed, worst, expected, True)


def duplicates(conn: psycopg.Connection, day: date, rule: dict) -> CheckResult:
    """No event_id of the day appears twice, in that day or in any other.

    The primary key is (event_id, event_date): it cannot catch the same event
    loaded under two dates, so this check does.
    """
    count = scalar(
        conn,
        """
        SELECT count(*) FROM (
            SELECT event_id FROM silver.events
            WHERE event_id IN (
                SELECT event_id FROM silver.events WHERE event_date = %s
            )
            GROUP BY event_id
            HAVING count(*) > 1
        ) AS duplicated
        """,
        (day,),
    )
    return CheckResult(
        "duplicates", rule["severity"], count == 0, count, "0 duplicated event_id"
    )


def rejection_rate(
    conn: psycopg.Connection, day: date, lookback_days: int, rule: dict
) -> CheckResult:
    """Rejected rows of the batch of the day / all rows of that batch.

    The accepted rows of a batch are the silver rows it delivered: their
    ingested_ts is the end of the batch day. Late events of the batch belong
    to earlier event dates, at most lookback_days earlier.
    """
    rejected, accepted = fetch_one(
        conn,
        """
        SELECT
            (SELECT count(*) FROM silver.rejected_events
             WHERE batch_date = %(day)s),
            (SELECT count(*) FROM silver.events
             WHERE event_date BETWEEN %(start)s AND %(day)s
               AND ingested_ts = (%(day)s::date + 1)::timestamp AT TIME ZONE 'UTC')
        """,
        {"day": day, "start": day - timedelta(days=lookback_days)},
    )
    total = rejected + accepted
    rate = rejected / total if total else None
    passed = rate is None or rate <= rule["max_rate"]
    expected = f"<= {rule['max_rate']:.1%} of the batch"
    return CheckResult("rejection_rate", rule["severity"], passed, rate, expected, True)


def referential_sanity(conn: psycopg.Connection, day: date, rule: dict) -> CheckResult:
    """No negative duration, no event that happened after it was received."""
    count = scalar(
        conn,
        """
        SELECT count(*) FROM silver.events
        WHERE event_date = %s AND (duration_ms < 0 OR event_ts > ingested_ts)
        """,
        (day,),
    )
    return CheckResult(
        "referential_sanity", rule["severity"], count == 0, count, "0 impossible rows"
    )


def gold_reconciliation(conn: psycopg.Connection, day: date, rule: dict) -> CheckResult:
    """Sessions in gold.app_usage_daily equal the app_close events in silver."""
    gold, silver = fetch_one(
        conn,
        """
        SELECT
            (SELECT coalesce(sum(sessions), 0) FROM gold.app_usage_daily
             WHERE event_date = %(day)s),
            (SELECT count(*) FROM silver.events
             WHERE event_date = %(day)s AND event_type = 'app_close')
        """,
        {"day": day},
    )
    return CheckResult(
        "gold_reconciliation",
        rule["severity"],
        gold == silver,
        gold,
        f"{silver:,} sessions (silver)",
    )


def run_checks(
    conn: psycopg.Connection, day: date, lookback_days: int, rules: dict
) -> list[CheckResult]:
    return [
        freshness(conn, day, rules["freshness"]),
        volume_anomaly(conn, day, rules["volume_anomaly"]),
        null_rate(conn, day, rules["null_rate"]),
        duplicates(conn, day, rules["duplicates"]),
        rejection_rate(conn, day, lookback_days, rules["rejection_rate"]),
        referential_sanity(conn, day, rules["referential_sanity"]),
        gold_reconciliation(conn, day, rules["gold_reconciliation"]),
    ]


def save_results(
    conn: psycopg.Connection, day: date, results: list[CheckResult]
) -> None:
    """Replace the results of the day (same transaction as the caller)."""
    conn.execute("DELETE FROM quality.check_results WHERE check_date = %s", (day,))
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO quality.check_results
                (check_date, check_name, severity, passed, observed, expected)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            [
                (day, r.name, r.severity, r.passed, r.observed, r.expected)
                for r in results
            ],
        )


def main() -> None:
    args = parse_run_args(__doc__)
    rules = load_rules()
    with connect() as conn:
        results = run_checks(conn, args.date, args.lookback_days, rules)
        save_results(conn, args.date, results)

    for r in results:
        status = "PASS" if r.passed else "FAIL"
        print(f"{status}  {r.name:<20} [{r.severity}]  {r.describe()}")

    failed = [r for r in results if not r.passed]
    if failed:
        send_alert(format_alert(args.date, failed))
    # A non-zero exit code stops `make run-all` and marks the run as failed
    # for any scheduler that runs the pipeline.
    if any(r.severity == "critical" for r in failed):
        sys.exit(1)


if __name__ == "__main__":
    main()
