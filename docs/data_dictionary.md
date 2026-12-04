# Data dictionary

Every table of the warehouse, with business definitions. The DDL lives in [`sql/schema/`](../sql/schema).

## Conventions

- All timestamps are `TIMESTAMPTZ`, stored and computed in UTC.
- `event_date` is the UTC date of `event_ts`, when the event happened on the device. It is never the arrival date.
- A day in a gold table covers `00:00` to `24:00` UTC of `event_date`.

## Files (before the warehouse)

| Layer | Path | Format | Partition |
|---|---|---|---|
| Bronze | `data/bronze/batch_date=YYYY-MM-DD/events.jsonl` | JSON lines, raw | Arrival day (`batch_date`) |
| Silver | `data/silver/event_date=YYYY-MM-DD/*.parquet` | Parquet, typed | Event day |
| Quarantine | `data/quarantine/batch_date=YYYY-MM-DD/*.parquet` | Parquet | Arrival day |

## `silver.events`

One row per valid, deduplicated event. Partitioned by range on `event_date`, one partition per day (`silver.events_YYYYMMDD`), plus a `DEFAULT` partition for dates the load has not created yet.

| Column | Type | Nullable | Definition |
|---|---|---|---|
| `event_id` | `UUID` | no | Unique event identifier, set by the device |
| `user_id` | `BIGINT` | no | Anonymous user identifier |
| `device_model` | `TEXT` | no | Device model, e.g. `Pixel 8` |
| `os_version` | `TEXT` | yes | OS version, e.g. `Android 15` |
| `app_id` | `TEXT` | no | Application identifier, e.g. `com.example.app01` |
| `event_type` | `TEXT` | no | `app_open`, `app_close`, `screen_view`, `click` or `crash` |
| `event_ts` | `TIMESTAMPTZ` | no | When the event happened on the device |
| `ingested_ts` | `TIMESTAMPTZ` | no | End of the batch day the event arrived in (next midnight UTC) |
| `duration_ms` | `INTEGER` | yes | Session length on `app_close`, time on screen on `screen_view`, null otherwise |
| `country` | `CHAR(2)` | yes | ISO 3166-1 alpha-2 country code |
| `event_date` | `DATE` | no | UTC date of `event_ts`, partition key |

Keys and indexes: primary key `(event_id, event_date)`, B-tree index `(event_date, user_id)`.

When a duplicate arrives, the copy from the earliest batch is kept.

## `silver.rejected_events`

Rows that broke a validation rule, kept instead of dropped.

| Column | Type | Definition |
|---|---|---|
| `raw_payload` | `JSONB` | The original event; a JSON string holding the raw line if it was not valid JSON |
| `reason` | `TEXT` | First rule broken, see below |
| `batch_date` | `DATE` | Batch the row arrived in |
| `rejected_ts` | `TIMESTAMPTZ` | When the row was rejected (changes on a re-run) |

Rejection reasons, checked in this order:

| Reason | Rule |
|---|---|
| `unparseable_record` | The line is not valid JSON, or a value has the wrong type |
| `null_<field>` | A required field is null: `event_id`, `user_id`, `device_model`, `app_id`, `event_type`, `event_ts` |
| `malformed_timestamp` | `event_ts` is not ISO 8601 with milliseconds and an offset |
| `future_timestamp` | `event_ts` is after the end of the batch day |
| `negative_duration` | `duration_ms < 0` |

## Gold tables

Rebuilt for the event dates of the lookback window on each run.

### `gold.daily_active_users`, one row per day

| Column | Definition |
|---|---|
| `event_date` | Day |
| `dau` | Distinct users with at least one event that day |
| `new_users` | Users whose first event ever, across all loaded history, is that day |
| `returning_users` | `dau - new_users` |

On the first loaded day every user is new (cold start).

### `gold.app_usage_daily`, one row per day and app

| Column | Definition |
|---|---|
| `active_users` | Distinct users with an event in the app that day |
| `sessions` | Number of `app_close` events. One session = one `app_close`, counted on the day it closes |
| `total_duration_ms` | Sum of the session lengths (`duration_ms` of `app_close`) |
| `avg_session_ms` | `total_duration_ms / sessions`, null when there is no session |

### `gold.device_daily`, one row per day and device model

| Column | Definition |
|---|---|
| `active_users` | Distinct users of the model that day |
| `crash_count` | Number of `crash` events |
| `crash_rate` | `crash_count / active_users`: crashes per active user, not per session |

### `gold.country_daily`, one row per day and country

| Column | Definition |
|---|---|
| `country` | Country code; null for users without a country, kept as its own row |
| `active_users` | Distinct users from the country that day |
| `sessions` | Number of `app_close` events |

## `quality.check_results`

One row per check and day. Re-running the checks of a day replaces its rows.

| Column | Type | Definition |
|---|---|---|
| `check_date` | `DATE` | Day checked |
| `check_name` | `TEXT` | See the README, "Data quality checks" |
| `severity` | `TEXT` | `critical` or `warning` |
| `passed` | `BOOLEAN` | Result |
| `observed` | `DOUBLE PRECISION` | Measured value: a row count or a rate between 0 and 1; null if there was nothing to measure |
| `expected` | `TEXT` | The rule, in words |
| `checked_ts` | `TIMESTAMPTZ` | When the check ran |
