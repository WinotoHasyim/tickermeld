"""Shared timestamp parsing and interval formatting."""

import argparse
from datetime import UTC, datetime, timedelta


def parse_timestamp(value: str) -> datetime:
    timestamp = datetime.fromisoformat(value)
    if timestamp.tzinfo is None:
        raise argparse.ArgumentTypeError("timestamp must include a timezone")
    return timestamp.astimezone(UTC)


def format_alpaca_interval(start_at: datetime, end_at: datetime) -> tuple[str, str]:
    if start_at.tzinfo is None or end_at.tzinfo is None:
        raise ValueError("start and end timestamps must include a timezone")
    if start_at >= end_at:
        raise ValueError("start timestamp must be before end timestamp")

    start = start_at.astimezone(UTC).isoformat()
    previous_microsecond = end_at.astimezone(UTC) - timedelta(microseconds=1)
    end = previous_microsecond.strftime("%Y-%m-%dT%H:%M:%S.%f") + "999Z"
    return start, end
