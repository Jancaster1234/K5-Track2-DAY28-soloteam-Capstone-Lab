"""Truy cập công cụ: MCP (qua LiteLLM /mcp hoặc trực tiếp), sandbox-runner, research-agent (A2A)."""
from __future__ import annotations

import json
import logging
import time
from typing import Any

import httpx
from a2a.client import A2ACardResolver, ClientConfig, create_client
from a2a.helpers import get_artifact_text, get_message_text, new_text_message
from a2a.types import Role, SendMessageRequest, TaskState

from day28_common.auth import TOOL_SERVER
from day28_common.mcp_client import MCPToolError, call_tool, list_tools

from . import config

log = logging.getLogger("agent.gateway")
SERVERS = ("mcp_data", "mcp_knowledge", "mcp_actions")


def _litellm_headers(user_jwt: str | None) -> dict:
    h = {"x-litellm-api-key": f"Bearer {config.LITELLM_KEY}", "x-mcp-servers": ",".join(SERVERS)}
    if user_jwt:
        for s in SERVERS:  # LiteLLM chuyển header này thành Authorization khi gọi MCP server tương ứng
            h[f"x-mcp-{s}-authorization"] = f"Bearer {user_jwt}"
    return h


async def mcp_call(tool: str, args: dict, user_jwt: str, traceparent: str | None = None) -> Any:
    server = TOOL_SERVER[tool]
    if config.MCP_VIA == "litellm":
        headers = _litellm_headers(user_jwt)
        if traceparent:
            headers["traceparent"] = traceparent
        return await call_tool(f"{config.LITELLM_URL}/mcp/", f"{server}-{tool}", args, headers)
    headers = {"Authorization": f"Bearer {user_jwt}"}
    if traceparent:
        headers["traceparent"] = traceparent
    return await call_tool(config.MCP_DIRECT[server], tool, args, headers)


_cache: dict[str, tuple[float, list[dict]]] = {}


async def mcp_tools(user_jwt: str, role: str) -> list[dict]:
    """Danh sách công cụ MCP (tên ngắn, mô tả, JSON schema) lấy qua gateway bằng JWT người dùng,
    cache theo vai trò (TTL). Quyền áp ở lớp agent (stub TỪ CHỐI) và kiểm lại ở từng MCP server."""
    hit = _cache.get(role)
    if hit is not None and time.time() - hit[0] < config.TOOLS_TTL:
        return hit[1]
    out: list[dict] = []
    if config.MCP_VIA == "litellm":
        raw = await list_tools(f"{config.LITELLM_URL}/mcp/", _litellm_headers(user_jwt))
        for t in raw:
            server, _, short = t["name"].partition("-")
            if server in SERVERS and short in TOOL_SERVER:
                out.append({**t, "name": short, "server": server})
    else:
        for server, url in config.MCP_DIRECT.items():
            for t in await list_tools(url, {"Authorization": f"Bearer {user_jwt}"}):
                if t["name"] in TOOL_SERVER:
                    out.append({**t, "server": server})
    if not out:
        raise MCPToolError("không lấy được danh sách công cụ MCP")
    _cache[role] = (time.time(), out)
    return out


async def sandbox_run(code: str) -> dict:
    async with httpx.AsyncClient(timeout=60) as http:
        r = await http.post(f"{config.SANDBOX_URL}/run", json={"code": code},
                            headers={"Authorization": f"Bearer {config.SANDBOX_TOKEN}"})
    if r.status_code >= 400:
        raise MCPToolError(f"sandbox lỗi HTTP {r.status_code}: {r.text[:200]}")
    return r.json()


async def sandbox_probe() -> dict:
    async with httpx.AsyncClient(timeout=60) as http:
        r = await http.get(f"{config.SANDBOX_URL}/probe", headers={"Authorization": f"Bearer {config.SANDBOX_TOKEN}"})
    r.raise_for_status()
    return r.json()


async def ask_research(question: str) -> dict:
    async with httpx.AsyncClient(headers={"Authorization": f"Bearer {config.A2A_TOKEN}"}, timeout=180) as http:
        card = await A2ACardResolver(httpx_client=http, base_url=config.RESEARCH_URL).get_agent_card()
        client = await create_client(agent=card, client_config=ClientConfig(streaming=False, httpx_client=http))
        try:
            task = None
            msg = new_text_message(question, role=Role.ROLE_USER)
            async for chunk in client.send_message(SendMessageRequest(message=msg)):
                if chunk.HasField("task"):
                    task = chunk.task
        finally:
            await client.close()
    if task is None:
        raise MCPToolError("research-agent không trả về task")
    state = TaskState.Name(task.status.state)
    note = get_message_text(task.status.message) if task.status.HasField("message") else ""
    arts = {a.name: get_artifact_text(a) for a in task.artifacts}
    sources = []
    if arts.get("sources"):
        try:
            sources = json.loads(arts["sources"])
        except ValueError:
            sources = arts["sources"]
    return {"task_id": task.id, "state": state, "status_message": note, "answer": arts.get("answer"),
            "sources": sources}
