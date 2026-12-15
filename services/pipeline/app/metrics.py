from __future__ import annotations

from datetime import datetime

from prometheus_client import Counter, Gauge

STEPS = Counter("day28_pipeline_steps_total", "Số lần chạy bước pipeline", ["step", "outcome"])
STEP_SECONDS = Gauge("day28_pipeline_step_last_seconds", "Thời gian chạy lần gần nhất của bước", ["step"])
GOLD_VERSION = Gauge("day28_pipeline_gold_version", "Phiên bản Gold đã công bố")
PUBLISHED = Gauge("day28_pipeline_published_seconds", "Unix time lần công bố Gold gần nhất")
CDC_DELAY = Gauge("day28_pipeline_cdc_delay_seconds", "Độ trễ CDC (nguồn commit -> bronze) của sự kiện mới nhất")
CONTRACT_FAILURES = Counter("day28_pipeline_contract_failures_total", "Số kiểm tra/sự kiện vi phạm", ["stage"])
ROWS = Gauge("day28_pipeline_rows", "Số dòng theo bảng", ["table"])
CDC_HEALS = Counter("day28_pipeline_cdc_heals_total", "Số lần watchdog gỡ kẹt replication slot")
LAST_OK = Gauge("day28_pipeline_step_last_ok_seconds", "Unix time lần chạy ok gần nhất", ["step"])


def set_publication(manifest: dict) -> None:
    if not manifest:
        return
    GOLD_VERSION.set(manifest.get("gold_version") or 0)
    ts = manifest.get("published_ms")
    if ts:
        PUBLISHED.set(ts / 1000)
    elif manifest.get("published_at"):
        PUBLISHED.set(datetime.fromisoformat(manifest["published_at"]).timestamp())
    if manifest.get("cdc_delay_seconds") is not None:
        CDC_DELAY.set(manifest["cdc_delay_seconds"])
