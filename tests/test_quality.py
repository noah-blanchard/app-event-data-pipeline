"""Tests for the quality checks: each rule on a passing and a failing fixture,
written straight into a test warehouse with SQL (no Spark needed)."""

import json
from datetime import date, timedelta

import pytest

from quality import alerting
from quality.alerting import format_alert, send_alert
from quality.checks import (
    CheckResult,
    duplicates,
    freshness,
    gold_reconciliation,
    load_rules,
    null_rate,
    referential_sanity,
    rejection_rate,
    run_checks,
    save_results,
    volume_anomaly,
)

DAY = date(2026, 10, 20)
RULES = load_rules()


def add_events(
    conn,
    day: date,
    count: int = 10,
    *,
    event_type: str = "click",
    duration_ms: int | None = None,
    country: str | None = "FR",
    event_id: str | None = None,
    ingested_day: date | None = None,
) -> None:
    """Insert count valid events on day, patched by the keyword arguments.

    Each event gets its own user and, unless given, a random event_id.
    """
    conn.execute(
        """
        INSERT INTO silver.events
        SELECT coalesce(%(event_id)s::uuid, gen_random_uuid()), n, 'Pixel 8',
               'Android 15', 'app01', %(event_type)s,
               (%(day)s::date + time '12:00') AT TIME ZONE 'UTC',
               (%(ingested)s::date + 1)::timestamp AT TIME ZONE 'UTC',
               %(duration_ms)s, %(country)s, %(day)s
        FROM generate_series(1, %(count)s) AS n
        """,
        {
            "event_id": event_id,
            "event_type": event_type,
            "day": day,
            "ingested": ingested_day or day,
            "duration_ms": duration_ms,
            "country": country,
            "count": count,
        },
    )


def add_rejected(conn, batch_date: date, count: int) -> None:
    conn.execute(
        """
        INSERT INTO silver.rejected_events
        SELECT '{}'::jsonb, 'null_user_id', %s, now()
        FROM generate_series(1, %s)
        """,
        (batch_date, count),
    )


def test_rules_file_has_a_valid_severity_for_every_check():
    assert set(RULES) == {
        "freshness",
        "volume_anomaly",
        "null_rate",
        "duplicates",
        "rejection_rate",
        "referential_sanity",
        "gold_reconciliation",
    }
    assert {rule["severity"] for rule in RULES.values()} <= {"critical", "warning"}


def test_freshness(db):
    assert not freshness(db, DAY, RULES["freshness"]).passed
    add_events(db, DAY, 1)
    assert freshness(db, DAY, RULES["freshness"]).passed


@pytest.mark.parametrize(
    ("rows", "passed"),
    [(100, True), (129, True), (131, False), (69, False)],
)
def test_volume_anomaly_against_trailing_median(db, rows, passed):
    # A history of 100 rows a day, plus one incomplete day the median ignores.
    for days_ago, count in [(1, 100), (2, 100), (3, 100), (4, 5)]:
        add_events(db, DAY - timedelta(days=days_ago), count)
    add_events(db, DAY, rows)
    result = volume_anomaly(db, DAY, RULES["volume_anomaly"])
    assert result.passed is passed
    assert result.observed == rows


def test_volume_anomaly_skipped_without_enough_history(db):
    add_events(db, DAY - timedelta(days=1), 100)
    add_events(db, DAY, 1)
    result = volume_anomaly(db, DAY, RULES["volume_anomaly"])
    assert result.passed
    assert result.expected.startswith("skipped")


def test_null_rate(db):
    add_events(db, DAY, 95)
    add_events(db, DAY, 5, country=None)
    result = null_rate(db, DAY, RULES["null_rate"])
    assert result.passed
    assert result.observed == pytest.approx(0.05)

    add_events(db, DAY, 1, country=None)
    assert not null_rate(db, DAY, RULES["null_rate"]).passed


def test_duplicates_across_dates(db):
    add_events(db, DAY, 10)
    assert duplicates(db, DAY, RULES["duplicates"]).passed
    # The primary key (event_id, event_date) accepts the same event on two
    # dates: only the check catches it.
    event_id = "00000000-0000-4000-8000-000000000001"
    add_events(db, DAY, 1, event_id=event_id)
    add_events(db, DAY - timedelta(days=1), 1, event_id=event_id)
    result = duplicates(db, DAY, RULES["duplicates"])
    assert not result.passed
    assert result.observed == 1


def test_rejection_rate_counts_late_events_of_the_batch(db):
    # The batch of DAY delivered 90 events of DAY and 5 late ones of DAY - 1.
    add_events(db, DAY, 90)
    add_events(db, DAY - timedelta(days=1), 5, ingested_day=DAY)
    # Delivered by the previous batch: not part of this one.
    add_events(db, DAY - timedelta(days=1), 50)
    add_rejected(db, DAY, 5)
    result = rejection_rate(db, DAY, 2, RULES["rejection_rate"])
    assert result.observed == pytest.approx(5 / 100)
    assert result.passed

    add_rejected(db, DAY, 1)
    assert not rejection_rate(db, DAY, 2, RULES["rejection_rate"]).passed


def test_referential_sanity(db):
    add_events(db, DAY, 10, event_type="app_close", duration_ms=1_000)
    assert referential_sanity(db, DAY, RULES["referential_sanity"]).passed
    add_events(db, DAY, 1, event_type="app_close", duration_ms=-1)
    assert not referential_sanity(db, DAY, RULES["referential_sanity"]).passed


def test_gold_reconciliation(db):
    add_events(db, DAY, 3, event_type="app_close", duration_ms=1_000)
    db.execute(
        "INSERT INTO gold.app_usage_daily VALUES (%s, 'app01', 3, 3, 3000, 1000)",
        (DAY,),
    )
    assert gold_reconciliation(db, DAY, RULES["gold_reconciliation"]).passed
    add_events(db, DAY, 1, event_type="app_close", duration_ms=1_000)
    assert not gold_reconciliation(db, DAY, RULES["gold_reconciliation"]).passed


def test_save_results_replaces_the_day(db):
    add_events(db, DAY, 10)
    results = run_checks(db, DAY, 2, RULES)
    save_results(db, DAY, results)
    save_results(db, DAY, results)
    count = db.execute(
        "SELECT count(*) FROM quality.check_results WHERE check_date = %s", (DAY,)
    ).fetchone()
    assert count == (len(results),)


FAILED = CheckResult("volume_anomaly", "warning", False, 612_430, "871,200 ± 30%")


def test_format_alert():
    assert format_alert(DAY, [FAILED]) == (
        "[warning] volume_anomaly on 2026-10-20\n"
        "observed=612,430  expected=871,200 ± 30%"
    )


def test_send_alert_without_url_only_logs(monkeypatch, capsys):
    def fail(*args, **kwargs):
        raise AssertionError("no request expected")

    monkeypatch.setattr(alerting.urllib.request, "urlopen", fail)
    send_alert("hello", url="")
    assert "hello" in capsys.readouterr().err


def test_send_alert_posts_json_to_the_webhook(monkeypatch):
    sent = []

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    def urlopen(request, timeout):
        sent.append(request)
        return Response()

    monkeypatch.setattr(alerting.urllib.request, "urlopen", urlopen)
    send_alert("hello", url="https://hooks.example.com/abc")
    assert sent[0].full_url == "https://hooks.example.com/abc"
    assert json.loads(sent[0].data) == {"content": "hello", "text": "hello"}


def test_send_alert_survives_a_network_error(monkeypatch, capsys):
    def urlopen(request, timeout):
        raise OSError("connection refused")

    monkeypatch.setattr(alerting.urllib.request, "urlopen", urlopen)
    send_alert("hello", url="https://hooks.example.com/abc")
    assert "Alert not sent" in capsys.readouterr().err
