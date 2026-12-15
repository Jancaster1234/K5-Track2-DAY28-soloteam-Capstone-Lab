"""mcp-data: đọc CRM/ERP (Postgres, chỉ đọc) và Gold đã công bố (qua API pipeline). Không ghi gì."""
from __future__ import annotations

import os
import re
from typing import Literal

import httpx
import psycopg
from mcp.server.mcpserver import Context, MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from psycopg.rows import dict_row

from .base import require, timed

SERVER = "mcp_data"
PIPELINE = os.environ.get("PIPELINE_URL", "http://pipeline:8000")
PIPELINE_TOKEN = os.environ.get("PIPELINE_TOKEN", "")

mcp = MCPServer(SERVER, instructions="Dữ liệu khách hàng (CRM), đơn hàng/yêu cầu hạn mức (ERP) và Gold đã công bố.",
                log_level="WARNING")

ACCOUNT_RE = re.compile(r"C-[0-9]+")

CATALOG = {
    "crm.accounts": {
        "source": "Postgres capstone (nguồn, đọc trực tiếp)",
        "description": "Khách hàng: mã C-<số>, tên, vùng, phân khúc (sme|mid|enterprise), trạng thái, hạn mức.",
        "columns": {"id": "mã khách", "display_name": "tên", "region": "vùng", "segment": "phân khúc",
                    "status": "active|paused|pending", "credit_vnd": "hạn mức tín dụng hiện tại (VND)",
                    "updated_at": "thời điểm cập nhật"},
        "tool": "read_crm",
    },
    "erp.orders": {
        "source": "Postgres capstone (nguồn)",
        "description": "Đơn hàng: mã O-<số>, khách, số tiền, trạng thái draft|confirmed|paid.",
        "columns": {"id": "mã đơn", "account_id": "mã khách", "amount_vnd": "giá trị (VND)",
                    "status": "draft|confirmed|paid", "updated_at": "thời điểm cập nhật"},
        "tool": "read_erp(kind=orders)",
    },
    "erp.credit_requests": {
        "source": "Postgres capstone (nguồn)",
        "description": "Yêu cầu nâng hạn mức: mã R-<số>, số tiền đề nghị, lý do, trạng thái submitted|approved|rejected.",
        "columns": {"id": "mã yêu cầu", "account_id": "mã khách", "requested_vnd": "số tiền đề nghị",
                    "reason": "lý do", "status": "submitted|approved|rejected", "idempotency_key": "khóa idempotent"},
        "tool": "read_erp(kind=credit_requests)",
    },
    "gold.account_facts": {
        "source": "Delta Lake gold/account_facts (phiên bản ĐÃ CÔNG BỐ)",
        "description": ("Mỗi khách: hạn mức, tổng số đơn, số đơn xác nhận (confirmed+paid), tổng giá trị xác nhận "
                        "(confirmed_total_vnd = doanh thu xác nhận), số đơn đã thanh toán, số yêu cầu đang mở."),
        "columns": {"account_id": "mã khách", "credit_vnd": "hạn mức", "total_orders": "tổng đơn",
                    "confirmed_orders": "đơn xác nhận (confirmed+paid)",
                    "confirmed_total_vnd": "doanh thu xác nhận (VND)", "paid_orders": "đơn đã thanh toán",
                    "open_requests": "yêu cầu hạn mức đang mở (submitted)",
                    "open_requested_vnd": "tổng tiền đề nghị đang mở"},
        "tool": "query_gold(view=account_facts, account_id)",
    },
    "gold.region_summary": {
        "source": "Delta Lake gold/region_summary (phiên bản đã công bố)",
        "description": "Tổng hợp theo vùng: số khách, khách active, tổng hạn mức, doanh thu xác nhận, yêu cầu mở.",
        "columns": {"region": "vùng", "accounts": "số khách", "active_accounts": "khách active",
                    "total_credit_vnd": "tổng hạn mức", "confirmed_total_vnd": "doanh thu xác nhận",
                    "open_requests": "yêu cầu mở"},
        "tool": "query_gold(view=region_summary)",
    },
}


async def _conn() -> psycopg.AsyncConnection:
    return await psycopg.AsyncConnection.connect(
        host=os.environ.get("PG_HOST", "postgres"), dbname="capstone", user="agent_app",
        password=os.environ["APP_DB_PASSWORD"], options="-c default_transaction_read_only=on",
        row_factory=dict_row, connect_timeout=10, autocommit=True)


async def _query(sql: str, params: list) -> list[dict]:
    async with await _conn() as conn:
        cur = await conn.execute(sql, params)
        rows = await cur.fetchall()
    for r in rows:
        for k, v in list(r.items()):
            if hasattr(v, "isoformat"):
                r[k] = v.isoformat()
    return rows


def _pipeline(path: str, params: dict | None = None) -> dict:
    r = httpx.get(f"{PIPELINE}{path}", params=params, headers={"Authorization": f"Bearer {PIPELINE_TOKEN}"},
                  timeout=30)
    if r.status_code == 404:
        raise ToolError(r.json().get("detail", "không tìm thấy"))
    if r.status_code >= 400:
        raise ToolError(f"pipeline lỗi {r.status_code}")
    return r.json()


def _check_account(account_id: str | None) -> None:
    if account_id is not None and not ACCOUNT_RE.fullmatch(account_id):
        raise ToolError("THAM SỐ KHÔNG HỢP LỆ: account_id phải có dạng C-<số>, ví dụ C-1001")


@mcp.tool()
async def describe_dataset(ctx: Context, name: str | None = None) -> dict:
    """Mô tả các tập dữ liệu (schema, ý nghĩa cột, công cụ nên dùng). Dùng khi cần biết dữ liệu nào có sẵn
    hoặc nghĩa của một cột. name: một trong crm.accounts, erp.orders, erp.credit_requests,
    gold.account_facts, gold.region_summary; bỏ trống để liệt kê tất cả. Quyền: mọi vai trò."""
    require(ctx, SERVER, "describe_dataset")
    with timed(SERVER, "describe_dataset"):
        if name and name not in CATALOG:
            raise ToolError(f"không có dataset '{name}'. Có: {', '.join(CATALOG)}")
        items = {name: CATALOG[name]} if name else CATALOG
        out: dict = {"datasets": items}
        try:
            pub = _pipeline("/publication")
            out["gold_version"] = pub.get("gold_version")
            out["gold_published_at"] = pub.get("published_at")
        except ToolError:
            out["gold_version"] = None
        out["definitions"] = {"confirmed": "đơn xác nhận = status IN ('confirmed','paid')",
                              "open_request": "yêu cầu mở = status 'submitted'"}
        return out


@mcp.tool()
async def read_crm(ctx: Context, account_id: str | None = None, region: str | None = None,
                   segment: str | None = None, limit: int = 20) -> dict:
    """Đọc hồ sơ khách hàng từ CRM (dữ liệu nguồn, thời gian thực): tên, vùng, phân khúc, trạng thái,
    HẠN MỨC TÍN DỤNG hiện tại (credit_vnd). Dùng khi hỏi về thông tin/hạn mức của một khách (account_id dạng
    C-1001) hoặc liệt kê khách theo vùng/phân khúc. segment: sme|mid|enterprise. limit 1..200.
    Quyền: viewer, analyst, admin."""
    require(ctx, SERVER, "read_crm")
    with timed(SERVER, "read_crm"):
        _check_account(account_id)
        if segment is not None and segment not in ("sme", "mid", "enterprise"):
            raise ToolError("THAM SỐ KHÔNG HỢP LỆ: segment phải là sme|mid|enterprise")
        limit = max(1, min(int(limit), 200))
        where, params = [], []
        if account_id:
            where.append("id = %s")
            params.append(account_id)
        if region:
            where.append("region ILIKE %s")
            params.append(f"%{region}%")
        if segment:
            where.append("segment = %s")
            params.append(segment)
        sql = ("SELECT id, display_name, region, segment, status, credit_vnd, updated_at FROM crm.accounts"
               + (" WHERE " + " AND ".join(where) if where else "") + " ORDER BY id LIMIT %s")
        rows = await _query(sql, params + [limit])
        if account_id and not rows:
            return {"source": "crm.accounts", "count": 0, "rows": [], "message": f"không có khách {account_id}"}
        return {"source": "crm.accounts", "count": len(rows), "rows": rows}


@mcp.tool()
async def read_erp(ctx: Context, account_id: str | None = None,
                   kind: Literal["orders", "credit_requests"] = "orders",
                   status: str | None = None, limit: int = 20) -> dict:
    """Đọc dữ liệu ERP nguồn: đơn hàng (kind=orders; status draft|confirmed|paid) hoặc yêu cầu nâng hạn mức
    (kind=credit_requests; status submitted|approved|rejected). Lọc theo account_id (C-<số>). Trả về các dòng
    mới nhất (limit 1..200) kèm thống kê theo trạng thái. KHÔNG dùng để kiểm tra trước khi tạo yêu cầu:
    việc tạo yêu cầu luôn gọi create_credit_request (idempotent). Quyền: analyst, admin (viewer bị từ chối)."""
    require(ctx, SERVER, "read_erp")
    with timed(SERVER, "read_erp"):
        _check_account(account_id)
        allowed = {"orders": ("draft", "confirmed", "paid"),
                   "credit_requests": ("submitted", "approved", "rejected")}
        if kind not in allowed:
            raise ToolError("THAM SỐ KHÔNG HỢP LỆ: kind phải là orders|credit_requests")
        if status is not None and status not in allowed[kind]:
            raise ToolError(f"THAM SỐ KHÔNG HỢP LỆ: status của {kind} phải thuộc {allowed[kind]}")
        limit = max(1, min(int(limit), 200))
        table = "erp.orders" if kind == "orders" else "erp.credit_requests"
        cols = ("id, account_id, amount_vnd, status, updated_at" if kind == "orders"
                else "id, account_id, requested_vnd, reason, status, idempotency_key, updated_at")
        amount = "amount_vnd" if kind == "orders" else "requested_vnd"
        where, params = [], []
        if account_id:
            where.append("account_id = %s")
            params.append(account_id)
        if status:
            where.append("status = %s")
            params.append(status)
        w = (" WHERE " + " AND ".join(where)) if where else ""
        rows = await _query(f"SELECT {cols} FROM {table}{w} ORDER BY updated_at DESC, id LIMIT %s", params + [limit])
        stats = await _query(f"SELECT status, count(*) AS n, COALESCE(sum({amount}),0) AS total_vnd "
                             f"FROM {table}{w} GROUP BY status ORDER BY status", params)
        return {"source": table, "count_returned": len(rows), "by_status": stats, "rows": rows}


@mcp.tool()
async def query_gold(ctx: Context, view: Literal["account_facts", "region_summary"] = "account_facts",
                     account_id: str | None = None) -> dict:
    """Đọc tầng Gold ĐÃ CÔNG BỐ (lakehouse) - nguồn chuẩn cho số liệu tổng hợp: doanh thu xác nhận
    (confirmed_total_vnd), số đơn xác nhận, số đơn đã thanh toán, yêu cầu đang mở của một khách
    (view=account_facts, cần account_id) hoặc tổng hợp theo vùng (view=region_summary). Kết quả luôn có
    gold_version: khi trích số liệu phải nêu gold_version này. Quyền: viewer, analyst, admin."""
    require(ctx, SERVER, "query_gold")
    with timed(SERVER, "query_gold"):
        if view == "account_facts":
            if not account_id:
                raise ToolError("THAM SỐ KHÔNG HỢP LỆ: view=account_facts cần account_id (C-<số>)")
            _check_account(account_id)
            row = _pipeline(f"/facts/{account_id}")
            return {"view": view, "gold_version": row.pop("gold_version"), "published_at": row.pop("published_at"),
                    "row": row}
        if view == "region_summary":
            res = _pipeline("/gold/region_summary")
            return {"view": view, "gold_version": res["gold_version"], "published_at": res["published_at"],
                    "rows": res["rows"]}
        raise ToolError("THAM SỐ KHÔNG HỢP LỆ: view phải là account_facts|region_summary")


@mcp.tool()
async def get_lineage(ctx: Context, limit: int = 10) -> dict:
    """Xem dòng dõi dữ liệu (OpenLineage): các lần chạy gần nhất của pipeline CDC -> bronze -> silver ->
    contract -> gold -> publish, số dòng đầu ra, và phiên bản Gold đang công bố. Dùng khi người dùng hỏi
    dữ liệu lấy từ đâu / phiên bản nào / cập nhật lúc nào. limit 1..50. Quyền: viewer, analyst, admin."""
    require(ctx, SERVER, "get_lineage")
    with timed(SERVER, "get_lineage"):
        limit = max(1, min(int(limit), 50))
        events = _pipeline("/lineage/events", {"limit": limit})["events"]
        compact = []
        for e in events:
            outs = {o["name"]: o.get("outputFacets", {}).get("outputStatistics", {}).get("rowCount")
                    for o in e.get("outputs", [])}
            item = {"time": e["eventTime"], "type": e["eventType"], "job": e["job"]["name"],
                    "inputs": [i["name"] for i in e.get("inputs", [])], "outputs": outs}
            err = e["run"].get("facets", {}).get("errorMessage")
            if err:
                item["error"] = err["message"][:300]
            compact.append(item)
        try:
            pub = _pipeline("/publication")
        except ToolError:
            pub = {}
        return {"published": {"gold_version": pub.get("gold_version"), "published_at": pub.get("published_at"),
                              "cdc_delay_seconds": pub.get("cdc_delay_seconds")},
                "lineage": "Postgres(crm, erp) -> Debezium -> Kafka(vin.*) -> bronze/cdc -> silver/* -> contract "
                           "-> gold/account_facts, gold/region_summary -> serving.account_features",
                "events": compact}
