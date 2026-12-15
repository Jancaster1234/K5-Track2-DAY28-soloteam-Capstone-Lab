"""Client MCP (streamable HTTP) gọn: một phiên ngắn cho mỗi lời gọi, gắn JWT của người gọi."""
from __future__ import annotations

import json
from typing import Any

from mcp import ClientSession
from mcp.client.streamable_http import create_mcp_http_client, streamable_http_client


class MCPToolError(Exception):
    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


def _content_to_obj(result) -> Any:
    texts = [c.text for c in (result.content or []) if getattr(c, "type", "") == "text"]
    text = "\n".join(texts)
    if result.is_error:
        raise MCPToolError(text or "lỗi công cụ")
    if getattr(result, "structured_content", None):
        sc = result.structured_content
        if isinstance(sc, dict) and set(sc) == {"result"}:
            return sc["result"]
        return sc
    try:
        return json.loads(text)
    except ValueError:
        return text


async def _session_call(url: str, headers: dict, fn):
    try:
        async with create_mcp_http_client(headers=headers) as http:
            async with streamable_http_client(url, http_client=http) as (read, write):
                async with ClientSession(read, write) as session:
                    await session.initialize()
                    return await fn(session)
    except MCPToolError:
        raise
    except BaseException as exc:  # noqa: BLE001 - ExceptionGroup của anyio bọc lỗi HTTP
        msg = _unwrap(exc)
        status = 403 if ("403" in msg or msg.startswith("TỪ CHỐI")) else (401 if "401" in msg else None)
        raise MCPToolError(msg, status) from exc


def _unwrap(exc: BaseException) -> str:
    while isinstance(exc, BaseExceptionGroup) and exc.exceptions:
        exc = exc.exceptions[0]
    if isinstance(exc, MCPToolError):
        return str(exc)
    resp = getattr(exc, "response", None)
    if resp is not None and resp.status_code == 403:
        return "TỪ CHỐI: máy chủ MCP từ chối (HTTP 403) - vai trò không đủ quyền"
    if resp is not None:
        try:
            return f"HTTP {resp.status_code}: {resp.json().get('error', resp.text[:200])}"
        except Exception:  # noqa: BLE001
            return f"HTTP {resp.status_code}"
    return f"{type(exc).__name__}: {exc}"


async def call_tool(url: str, name: str, args: dict, headers: dict) -> Any:
    async def fn(session):
        return _content_to_obj(await session.call_tool(name, args))
    return await _session_call(url, headers, fn)


async def list_tools(url: str, headers: dict) -> list[dict]:
    async def fn(session):
        res = await session.list_tools()
        return [{"name": t.name, "description": t.description or "", "input_schema": t.input_schema}
                for t in res.tools]
    return await _session_call(url, headers, fn)
