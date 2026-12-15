"""mcp-actions: thao tác GHI duy nhất - tạo yêu cầu nâng hạn mức, idempotent theo idempotency_key."""
from __future__ import annotations

import hashlib
import os
import re

import psycopg
from mcp.server.mcpserver import Context, MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from psycopg.rows import dict_row

from .base import require, timed

SERVER = "mcp_actions"
MAX_REQUEST_VND = 5_000_000_000

mcp = MCPServer(SERVER, instructions="Ghi có kiểm soát vào ERP (idempotent).", log_level="WARNING")


def request_id_for(key: str) -> str:
    """Mã R-<số> suy ra XÁC ĐỊNH từ idempotency_key: cùng key -> cùng mã."""
    n = int(hashlib.sha256(key.encode()).hexdigest()[:12], 16) % 9_000_000_000 + 1_000_000_000
    return f"R-{n}"


async def _conn() -> psycopg.AsyncConnection:
    return await psycopg.AsyncConnection.connect(
        host=os.environ.get("PG_HOST", "postgres"), dbname="capstone", user="agent_app",
        password=os.environ["APP_DB_PASSWORD"], row_factory=dict_row, connect_timeout=10)


@mcp.tool()
async def create_credit_request(ctx: Context, account_id: str, requested_vnd: int, reason: str,
                                idempotency_key: str) -> dict:
    """Tạo yêu cầu nâng hạn mức tín dụng (ghi vào erp.credit_requests, trạng thái submitted).
    Chỉ dùng khi người dùng nêu RÕ mã khách C-<số>, số tiền và lý do. Idempotent: gọi lại với cùng
    idempotency_key trả về cùng request_id, không tạo dòng mới (idempotent_replay=true).
    Ràng buộc: 0 < requested_vnd <= 5.000.000.000; idempotency_key 8-80 ký tự; khách phải tồn tại.
    Quyền: analyst, admin (viewer bị từ chối)."""
    c = require(ctx, SERVER, "create_credit_request")
    with timed(SERVER, "create_credit_request"):
        if not re.fullmatch(r"C-[0-9]+", account_id or ""):
            raise ToolError("THAM SỐ KHÔNG HỢP LỆ: account_id phải có dạng C-<số>")
        try:
            amount = int(requested_vnd)
        except (TypeError, ValueError) as exc:
            raise ToolError("THAM SỐ KHÔNG HỢP LỆ: requested_vnd phải là số nguyên VND") from exc
        if not 0 < amount <= MAX_REQUEST_VND:
            raise ToolError("THAM SỐ KHÔNG HỢP LỆ: 0 < requested_vnd <= 5.000.000.000")
        reason = (reason or "").strip()
        if not reason or len(reason) > 500:
            raise ToolError("THAM SỐ KHÔNG HỢP LỆ: cần lý do (1-500 ký tự)")
        key = (idempotency_key or "").strip()
        if not 8 <= len(key) <= 80 or not re.fullmatch(r"[A-Za-z0-9._:\-]+", key):
            raise ToolError("THAM SỐ KHÔNG HỢP LỆ: idempotency_key 8-80 ký tự [A-Za-z0-9._:-]")

        rid = request_id_for(key)
        async with await _conn() as conn:
            async with conn.transaction():
                acc = await (await conn.execute("SELECT id FROM crm.accounts WHERE id = %s", [account_id])).fetchone()
                if acc is None:
                    raise ToolError(f"Khách hàng {account_id} không tồn tại")
                row = await (await conn.execute(
                    """INSERT INTO erp.credit_requests (id, account_id, requested_vnd, reason, status,
                                                         idempotency_key, created_by, updated_at)
                       VALUES (%s, %s, %s, %s, 'submitted', %s, %s, now())
                       ON CONFLICT (idempotency_key) DO NOTHING
                       RETURNING id, status""",
                    [rid, account_id, amount, reason, key, c["sub"]])).fetchone()
                if row is not None:
                    return {"request_id": row["id"], "status": row["status"], "created": True,
                            "idempotent_replay": False, "account_id": account_id, "requested_vnd": amount}
                prev = await (await conn.execute(
                    "SELECT id, account_id, requested_vnd, status FROM erp.credit_requests "
                    "WHERE idempotency_key = %s", [key])).fetchone()
        if prev["account_id"] != account_id or prev["requested_vnd"] != amount:
            raise ToolError("idempotency_key đã được dùng cho một yêu cầu khác")
        return {"request_id": prev["id"], "status": prev["status"], "created": False,
                "idempotent_replay": True, "account_id": account_id, "requested_vnd": amount}
