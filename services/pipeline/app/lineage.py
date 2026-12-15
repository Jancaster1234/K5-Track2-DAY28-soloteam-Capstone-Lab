"""Sự kiện OpenLineage (RunEvent START/COMPLETE/FAIL) ghi vào lake/lineage/YYYYMMDD/*.json."""
from __future__ import annotations

import collections
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

from . import lake

NAMESPACE = "vin-day28"
PRODUCER = "https://github.com/vin-day28/pipeline"
SCHEMA_URL = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/definitions/RunEvent"

_recent: collections.deque = collections.deque(maxlen=500)
_lock = threading.Lock()
_loaded = False


def run_id(airflow_run_id: str, step: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"{airflow_run_id}/{step}"))


def _dataset(name: str, rows: int | None = None) -> dict:
    ds: dict = {"namespace": f"s3://{lake.BUCKET}", "name": name}
    if rows is not None:
        ds["outputFacets"] = {"outputStatistics": {
            "_producer": PRODUCER,
            "_schemaURL": "https://openlineage.io/spec/facets/1-0-2/OutputStatisticsOutputDatasetFacet.json",
            "rowCount": int(rows)}}
    return ds


def emit(event_type: str, step: str, airflow_run_id: str, inputs: list[str] | None = None,
         outputs: dict[str, int | None] | None = None, error: str | None = None,
         extra: dict | None = None) -> dict:
    now = datetime.now(timezone.utc)
    event = {
        "eventType": event_type,
        "eventTime": now.isoformat(),
        "producer": PRODUCER,
        "schemaURL": SCHEMA_URL,
        "run": {"runId": run_id(airflow_run_id, step),
                "facets": {"airflow": {"_producer": PRODUCER, "airflow_run_id": airflow_run_id}}},
        "job": {"namespace": NAMESPACE, "name": f"pipeline.{step}"},
        "inputs": [_dataset(n) for n in (inputs or [])],
        "outputs": [_dataset(n, r) for n, r in (outputs or {}).items()],
    }
    if error:
        event["run"]["facets"]["errorMessage"] = {"_producer": PRODUCER, "message": error[:2000],
                                                  "programmingLanguage": "python"}
    if extra:
        event["run"]["facets"]["day28"] = {"_producer": PRODUCER, **extra}
    key = f"lineage/{now:%Y%m%d}/{int(time.time() * 1000):013d}-{step}-{event_type}.json"
    lake.put_json(key, event)
    with _lock:
        _recent.append(event)
    return event


def recent(limit: int) -> list[dict]:
    global _loaded
    with _lock:
        if not _loaded:
            today = datetime.now(timezone.utc)
            keys: list[str] = []
            for d in (today - timedelta(days=1), today):
                keys += lake.list_keys(f"lineage/{d:%Y%m%d}/")
            loaded = [lake.get_json(k) for k in keys[-_recent.maxlen:]]
            seen = {(e["run"]["runId"], e["eventType"]) for e in _recent}
            merged = [e for e in loaded if e and (e["run"]["runId"], e["eventType"]) not in seen] + list(_recent)
            merged.sort(key=lambda e: e["eventTime"])
            _recent.clear()
            _recent.extend(merged[-_recent.maxlen:])
            _loaded = True
        items = list(_recent)
    return list(reversed(items[-limit:]))
