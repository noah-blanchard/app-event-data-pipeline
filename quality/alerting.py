"""Alerts on failed quality checks: always logged, also posted to a webhook
(Discord or Slack) when ALERT_WEBHOOK_URL is set."""

from __future__ import annotations

import json
import os
import sys
import urllib.request
from datetime import date
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    # Only for the type hint: quality.checks imports this module.
    from quality.checks import CheckResult


def format_alert(day: date, failed: list[CheckResult]) -> str:
    """One message for all the failed checks of a day, two lines per check:

    [warning] volume_anomaly on 2026-10-20
    observed=612,430  expected=871,200 ± 30% (trailing 7-day median)
    """
    blocks = [f"[{r.severity}] {r.name} on {day}\n{r.describe()}" for r in failed]
    return "\n\n".join(blocks)


def send_alert(message: str, url: str | None = None) -> None:
    """Log the message, then post it to the webhook if there is one.

    A failed post is logged but does not raise: the check results are
    already stored, and the exit code still reports a failed run.
    """
    print(message, file=sys.stderr)
    url = url if url is not None else os.environ.get("ALERT_WEBHOOK_URL", "")
    if not url:
        return
    # Discord reads "content", Slack reads "text"; each ignores the other.
    body = json.dumps({"content": message, "text": message}).encode()
    request = urllib.request.Request(
        url,
        data=body,
        # Discord refuses requests with Python's default User-Agent.
        headers={
            "Content-Type": "application/json",
            "User-Agent": "app-event-data-pipeline",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=10):
            pass
    except OSError as error:  # URLError and timeouts are OSErrors
        print(f"Alert not sent to the webhook: {error}", file=sys.stderr)
