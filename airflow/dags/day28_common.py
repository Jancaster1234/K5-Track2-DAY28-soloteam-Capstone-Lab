"""Gọi bước pipeline qua HTTP. Dữ liệu KHÔNG đi qua Airflow; mỗi task là một lời gọi idempotent."""
from __future__ import annotations

import os

import requests
from airflow.exceptions import AirflowFailException

PIPELINE = os.environ.get("PIPELINE_URL", "http://pipeline:8000")


def call_step(step: str, **context) -> dict:
    run_id = context["run_id"]
    r = requests.post(f"{PIPELINE}/steps/{step}", json={"airflow_run_id": run_id},
                      headers={"Authorization": f"Bearer {os.environ['PIPELINE_TOKEN']}"}, timeout=300)
    body = r.json() if r.headers.get("content-type", "").startswith("application/json") else {"raw": r.text[:500]}
    print(f"step={step} status={r.status_code} body={body}")
    if r.status_code == 422:
        # Vi phạm hợp đồng dữ liệu: fail NGAY, không retry -> các bước sau upstream_failed, Gold không công bố
        raise AirflowFailException(f"contract violation: {body.get('failed')}")
    if r.status_code == 409:
        raise AirflowFailException(f"conflict: {body.get('message')}")
    r.raise_for_status()  # lỗi khác (mạng, 5xx): Airflow retry theo cấu hình
    return body


def changed(step: str, **context) -> bool:
    """Cho ShortCircuitOperator: dừng sớm khi không có sự kiện mới."""
    return bool(call_step(step, **context).get("changed"))
