"""API pipeline: Airflow gọi từng bước qua HTTP; mcp-data đọc Gold đã công bố."""
from __future__ import annotations

import os
import threading
import time
from typing import Any

import pyarrow as pa
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel

from day28_common.auth import bearer, same_secret
from day28_common.logs import setup

from . import lake, lineage, metrics, steps

log = setup("pipeline")
app = FastAPI(title="day28 pipeline")
_lock = threading.Lock()
_TOKEN = os.environ.get("PIPELINE_TOKEN", "")


def require_token(request: Request) -> None:
    if not same_secret(bearer(request.headers.get("authorization")), _TOKEN):
        raise HTTPException(status_code=401, detail="cần bearer PIPELINE_TOKEN")


class StepBody(BaseModel):
    airflow_run_id: str = "manual"


@app.on_event("startup")
def _restore_metrics() -> None:
    try:
        metrics.set_publication(lake.get_json("manifests/latest.json") or {})
        for table in ("silver/accounts", "silver/orders", "silver/credit_requests", "gold/account_facts"):
            dt = lake.delta(table)
            if dt is not None:  # đọc số dòng từ metadata Delta, không quét dữ liệu
                adds = pa.table(dt.get_add_actions(flatten=True))  # arro3 -> pyarrow
                rows = sum(n or 0 for n in adds.column("num_records").to_pylist())
                metrics.ROWS.labels(table=table).set(rows)
    except Exception as exc:  # noqa: BLE001 - MinIO có thể chưa sẵn sàng
        log.warning("chưa khôi phục được metrics: %s", exc)


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/metrics")
def prom() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/steps/{name}", dependencies=[Depends(require_token)])
def run_step(name: str, body: StepBody | None = None) -> JSONResponse:
    fn = steps.STEPS.get(name)
    if fn is None:
        raise HTTPException(404, f"không có bước {name}")
    run_id = (body or StepBody()).airflow_run_id
    t0 = time.time()
    with _lock:  # một bước tại một thời điểm: tránh hai lượt cùng ghi Delta
        lineage.emit("START", name, run_id)
        try:
            res: dict[str, Any] = fn(run_id)
        except steps.ContractViolation as exc:
            metrics.STEPS.labels(step=name, outcome="rejected").inc()
            lineage.emit("FAIL", name, run_id, error=exc.payload["message"], extra={"failed": exc.payload["failed"]})
            log.warning("bước %s: %s", name, exc.payload["message"])
            return JSONResponse(status_code=422, content={**exc.payload, "step": name, "changed": False})
        except steps.Conflict as exc:
            metrics.STEPS.labels(step=name, outcome="conflict").inc()
            lineage.emit("FAIL", name, run_id, error=str(exc))
            return JSONResponse(status_code=409, content={"message": str(exc), "step": name, "changed": False})
        except Exception as exc:  # noqa: BLE001
            metrics.STEPS.labels(step=name, outcome="error").inc()
            lineage.emit("FAIL", name, run_id, error=f"{type(exc).__name__}: {exc}")
            log.exception("bước %s lỗi", name)
            return JSONResponse(status_code=500, content={"message": f"{type(exc).__name__}: {exc}", "step": name})
        inputs = res.pop("_inputs", None)
        outputs = res.pop("_outputs", None)
        lineage.emit("COMPLETE", name, run_id, inputs=inputs, outputs=outputs,
                     extra={"changed": bool(res.get("changed"))})
    metrics.STEPS.labels(step=name, outcome="ok").inc()
    metrics.LAST_OK.labels(step=name).set(time.time())
    metrics.STEP_SECONDS.labels(step=name).set(time.time() - t0)
    return JSONResponse({"step": name, "airflow_run_id": run_id, **res})


@app.get("/publication", dependencies=[Depends(require_token)])
def publication() -> dict:
    m = lake.get_json("manifests/latest.json")
    if not m:
        raise HTTPException(404, "Gold chưa được công bố")
    return m


_cache: dict[tuple[str, int], dict[str, dict]] = {}


def _published(path: str, version_key: str, key: str) -> tuple[dict, dict[str, dict]]:
    m = lake.get_json("manifests/latest.json")
    if not m:
        raise HTTPException(404, "Gold chưa được công bố")
    v = m[version_key]
    ck = (path, v)
    if ck not in _cache:
        rows = lake.read(path, v).to_pylist()
        _cache.clear() if len(_cache) > 8 else None
        _cache[ck] = {r[key]: r for r in rows}
    return m, _cache[ck]


@app.get("/facts/{account_id}", dependencies=[Depends(require_token)])
def facts(account_id: str) -> dict:
    m, rows = _published("gold/account_facts", "gold_version", "account_id")
    row = rows.get(account_id)
    if row is None:
        raise HTTPException(404, f"không có {account_id} trong Gold phiên bản {m['gold_version']}")
    return {**row, "gold_version": m["gold_version"], "published_at": m["published_at"]}


@app.get("/gold/region_summary", dependencies=[Depends(require_token)])
def region_summary() -> dict:
    m, rows = _published("gold/region_summary", "region_summary_version", "region")
    return {"gold_version": m["gold_version"], "region_summary_version": m["region_summary_version"],
            "published_at": m["published_at"], "rows": list(rows.values())}


@app.get("/tables", dependencies=[Depends(require_token)])
def tables() -> dict:
    out = {}
    for path in (steps.BRONZE, steps.BRONZE_QUARANTINE, *[f"silver/{t}" for t in steps.SILVER_TABLES],
                 "silver/documents", steps.DOC_BRONZE, "gold/account_facts", "gold/region_summary",
                 "quarantine/contract"):
        dt = lake.delta(path)
        if dt is None:
            out[path] = None
            continue
        out[path] = {"version": dt.version(), "rows": dt.to_pyarrow_dataset().count_rows()}
    return {"tables": out, "publication": lake.get_json("manifests/latest.json"),
            "contract": lake.get_json("contracts/latest.json")}


@app.get("/lineage/events", dependencies=[Depends(require_token)])
def lineage_events(limit: int = 20) -> dict:
    limit = max(1, min(limit, 200))
    return {"events": lineage.recent(limit)}


@app.get("/contracts/latest", dependencies=[Depends(require_token)])
def contract_latest() -> dict:
    return {"silver": lake.get_json("contracts/latest.json"),
            "documents": lake.get_json("contracts/documents_latest.json")}
