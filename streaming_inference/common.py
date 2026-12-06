"""Shared experiment identities, timestamps and durable JSON evidence helpers."""

import json
import os
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql.types import StringType, StructType

from feature_engineering.features import RAW_LOG_SCHEMA

STREAM_SCHEMA = StructType(list(RAW_LOG_SCHEMA.fields)).add("run_id", StringType(), nullable=False)
HEARTBEAT_SERVICE = "__watermark_clock__"


def epoch(value):
    if isinstance(value, (float, int)):
        return float(value)
    parsed = (
        datetime.fromisoformat(value.replace("Z", "+00:00")) if isinstance(value, str) else value
    )
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def iso_time(value):
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def window_key(record):
    return (
        record["run_id"],
        record["service"],
        epoch(record["window_start"]),
        epoch(record["window_end"]),
    )


def write_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")
    temporary.replace(path)
