from __future__ import annotations

import os

LITELLM_URL = os.environ.get("LITELLM_URL", "http://litellm:4000")
LITELLM_KEY = os.environ.get("LITELLM_KEY_AGENT", "")
LLM_MAX_TOKENS = int(os.environ.get("LLM_MAX_TOKENS", "4096"))

# litellm: gọi tool qua endpoint /mcp của LiteLLM (JWT người dùng chuyển tiếp qua header x-mcp-<server>-authorization)
# direct : gọi thẳng từng MCP server (dự phòng khi gỡ lỗi)
MCP_VIA = os.environ.get("MCP_VIA", "litellm")
MCP_DIRECT = {
    "mcp_data": os.environ.get("MCP_DATA_URL", "http://mcp-data:8000/mcp"),
    "mcp_knowledge": os.environ.get("MCP_KNOWLEDGE_URL", "http://mcp-knowledge:8000/mcp"),
    "mcp_actions": os.environ.get("MCP_ACTIONS_URL", "http://mcp-actions:8000/mcp"),
}
TOOLS_TTL = int(os.environ.get("TOOLS_TTL", "300"))

SANDBOX_URL = os.environ.get("SANDBOX_URL", "http://sandbox-runner:8000")
SANDBOX_TOKEN = os.environ.get("SANDBOX_TOKEN", "")
RESEARCH_URL = os.environ.get("RESEARCH_URL", "http://research-agent:8000")
A2A_TOKEN = os.environ.get("A2A_TOKEN", "")

AGENT_DB = dict(host=os.environ.get("PG_HOST", "postgres"), dbname="agent", user="agent_state",
                password=os.environ.get("AGENT_DB_PASSWORD", ""))

USERS = {  # user -> (mật khẩu từ env, vai trò)
    "analyst": (os.environ.get("ANALYST_PASSWORD", ""), "analyst"),
    "viewer": (os.environ.get("VIEWER_PASSWORD", ""), "viewer"),
    "admin": (os.environ.get("ADMIN_PASSWORD", ""), "admin"),
}
TOKEN_TTL = int(os.environ.get("TOKEN_TTL", "3600"))

LANGFUSE_HOST = os.environ.get("LANGFUSE_HOST", "http://langfuse-web:3000")
LANGFUSE_PUBLIC_KEY = os.environ.get("LANGFUSE_PUBLIC_KEY", "")
LANGFUSE_SECRET_KEY = os.environ.get("LANGFUSE_SECRET_KEY", "")
