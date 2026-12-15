"""Khung chung cho 3 MCP server: xác thực JWT ở MỖI server, kiểm quyền theo ma trận, metrics, /health.

Lớp 1 (HTTP, trước khi vào SDK): verify JWT; `tools/call` một công cụ ngoài quyền -> HTTP 403.
  `initialize`, `tools/list`, `ping`, `notifications/*` (chỉ metadata) được phép khi KHÔNG gửi token
  để gateway khám phá công cụ; nếu có gửi token thì token phải hợp lệ.
Lớp 2 (trong từng tool): `require(ctx, tool)` kiểm lại claims -> không tin lớp ngoài.
"""
from __future__ import annotations

import json
import time
from typing import Any

from mcp.server.mcpserver import Context, MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

from day28_common import auth

TOOL_CALLS = Counter("day28_mcp_tool_calls_total", "Lời gọi công cụ MCP", ["server", "tool", "outcome"])
TOOL_DENIED = Counter("day28_mcp_tool_denied_total", "Lời gọi bị từ chối", ["server", "tool", "role"])
TOOL_SECONDS = Histogram("day28_mcp_tool_seconds", "Thời gian chạy công cụ", ["server", "tool"])
AUTH_FAIL = Counter("day28_mcp_auth_failures_total", "Token thiếu/sai", ["server"])

DISCOVERY = {"initialize", "tools/list", "ping", "prompts/list", "resources/list", "resources/templates/list"}


def claims(ctx: Context) -> dict:
    req = ctx.request_context.request
    c = req.scope.get("day28_claims") if req is not None else None
    if not c:
        raise ToolError("CHƯA XÁC THỰC: cần bearer JWT")
    return c


def require(ctx: Context, server: str, tool: str) -> dict:
    c = claims(ctx)
    try:
        auth.check_tool(c["role"], tool)
    except auth.Forbidden as exc:
        TOOL_DENIED.labels(server=server, tool=tool, role=c["role"]).inc()
        raise ToolError(f"TỪ CHỐI: {exc}") from exc
    return c


class timed:
    """with timed(server, tool): đo thời gian + đếm outcome."""

    def __init__(self, server: str, tool: str):
        self.server, self.tool = server, tool

    def __enter__(self):
        self.t0 = time.perf_counter()
        return self

    def __exit__(self, exc_type, exc, tb):
        TOOL_SECONDS.labels(self.server, self.tool).observe(time.perf_counter() - self.t0)
        TOOL_CALLS.labels(self.server, self.tool, "error" if exc_type else "ok").inc()
        return False


async def _send_json(send, status: int, body: dict, headers: list | None = None) -> None:
    data = json.dumps(body, ensure_ascii=False).encode()
    hdrs = [(b"content-type", b"application/json"), (b"content-length", str(len(data)).encode())]
    await send({"type": "http.response.start", "status": status, "headers": hdrs + (headers or [])})
    await send({"type": "http.response.body", "body": data})


def build_app(mcp: MCPServer, server: str):
    inner = mcp.streamable_http_app(
        stateless_http=True, json_response=True,
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
    )

    async def app(scope, receive, send):
        if scope["type"] == "lifespan":
            return await inner(scope, receive, send)
        if scope["type"] != "http":
            return await inner(scope, receive, send)
        path = scope.get("path", "")
        if path == "/health":
            return await _send_json(send, 200, {"status": "ok", "server": server})
        if path == "/metrics":
            data = generate_latest()
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"content-type", CONTENT_TYPE_LATEST.encode())]})
            return await send({"type": "http.response.body", "body": data})
        if not path.startswith("/mcp"):
            return await _send_json(send, 404, {"error": "not found"})

        # Đọc toàn bộ body (nhỏ) để kiểm tra phương thức JSON-RPC, rồi phát lại cho SDK.
        body = b""
        more = True
        while more:
            msg = await receive()
            body += msg.get("body", b"")
            more = msg.get("more_body", False)
        methods: list[tuple[str, Any]] = []
        if scope.get("method") == "POST" and body:
            try:
                payload = json.loads(body)
                for item in payload if isinstance(payload, list) else [payload]:
                    methods.append((item.get("method", ""), item.get("params") or {}))
            except (ValueError, AttributeError):
                pass

        headers = {k.decode().lower(): v.decode() for k, v in scope.get("headers", [])}
        token = auth.bearer(headers.get("authorization"))
        www = [(b"www-authenticate", b'Bearer realm="vin-day28"')]
        only_discovery = methods and all(m in DISCOVERY or m.startswith("notifications/") for m, _ in methods)
        if token is None:
            if not only_discovery:
                AUTH_FAIL.labels(server).inc()
                return await _send_json(send, 401, {"error": "cần bearer JWT"}, www)
        else:
            try:
                c = auth.verify(token)
            except auth.AuthError as exc:
                AUTH_FAIL.labels(server).inc()
                return await _send_json(send, 401, {"error": str(exc)}, www)
            except auth.Forbidden as exc:
                return await _send_json(send, 403, {"error": str(exc)})
            for m, params in methods:
                if m == "tools/call":
                    tool = str(params.get("name", ""))
                    if tool in auth.TOOL_ROLES and c["role"] not in auth.TOOL_ROLES[tool]:
                        TOOL_DENIED.labels(server=server, tool=tool, role=c["role"]).inc()
                        return await _send_json(send, 403, {
                            "error": f"TỪ CHỐI: vai trò '{c['role']}' không được dùng công cụ '{tool}'"})
            scope["day28_claims"] = c

        sent = False

        async def replay():
            nonlocal sent
            if not sent:
                sent = True
                return {"type": "http.request", "body": body, "more_body": False}
            return await receive()

        role = (scope.get("day28_claims") or {}).get("role")
        if role and any(m == "tools/list" for m, _ in methods):
            return await inner(scope, replay, _filter_tools_send(send, role))
        await inner(scope, replay, send)

    return app


def _filter_tools_send(send, role: str):
    """Có JWT: `tools/list` chỉ trả công cụ vai trò được dùng (không lộ sự tồn tại của công cụ bị cấm)."""
    start: dict | None = None
    chunks: list[bytes] = []

    async def wrapped(message):
        nonlocal start
        if message["type"] == "http.response.start":
            start = message
            return None
        if message["type"] == "http.response.body":
            chunks.append(message.get("body", b""))
            if message.get("more_body"):
                return None
            data = b"".join(chunks)
            headers = [(k, v) for k, v in (start or {}).get("headers", []) if k.lower() != b"content-length"]
            ctype = dict((k.lower(), v) for k, v in headers).get(b"content-type", b"")
            if b"json" in ctype:
                try:
                    payload = json.loads(data)
                    items = payload if isinstance(payload, list) else [payload]
                    for item in items:
                        tools = (item.get("result") or {}).get("tools")
                        if isinstance(tools, list):
                            item["result"]["tools"] = [
                                t for t in tools
                                if t.get("name") not in auth.TOOL_ROLES or role in auth.TOOL_ROLES[t["name"]]]
                    data = json.dumps(payload, ensure_ascii=False).encode()
                except (ValueError, AttributeError, TypeError):
                    pass
            headers.append((b"content-length", str(len(data)).encode()))
            await send({**(start or {"type": "http.response.start", "status": 200}), "headers": headers})
            return await send({"type": "http.response.body", "body": data})
        return await send(message)

    return wrapped
