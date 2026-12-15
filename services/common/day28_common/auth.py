"""JWT dùng chung (HS256, iss="vin-day28") và ma trận quyền công cụ.

Mỗi service tự verify token: không tin service khác đã kiểm hộ.
"""
from __future__ import annotations

import hmac
import os
import time

import jwt

ISSUER = "vin-day28"
ALGORITHM = "HS256"
ROLES = ("viewer", "analyst", "admin", "research")
# Thứ bậc để lọc tài liệu theo min_role. research chỉ thấy tài liệu cấp viewer.
ROLE_RANK = {"viewer": 1, "research": 1, "analyst": 2, "admin": 3}
DOC_ROLES = ("viewer", "analyst", "admin")

_ALL_HUMAN = {"viewer", "analyst", "admin"}
_WRITERS = {"analyst", "admin"}

# Ma trận quyền (docs/API-SPEC.md). Nguồn sự thật duy nhất cho backend lẫn MCP server.
TOOL_ROLES: dict[str, set[str]] = {
    "describe_dataset": _ALL_HUMAN | {"research"},
    "read_crm": set(_ALL_HUMAN),
    "read_erp": set(_WRITERS),
    "query_gold": set(_ALL_HUMAN),
    "get_lineage": set(_ALL_HUMAN),
    "search_documents": _ALL_HUMAN | {"research"},
    "get_document": _ALL_HUMAN | {"research"},
    "create_credit_request": set(_WRITERS),
    "run_python": set(_ALL_HUMAN),
    "ask_research_agent": set(_WRITERS),
}

# Công cụ nào nằm ở MCP server nào
TOOL_SERVER = {
    "describe_dataset": "mcp_data",
    "read_crm": "mcp_data",
    "read_erp": "mcp_data",
    "query_gold": "mcp_data",
    "get_lineage": "mcp_data",
    "search_documents": "mcp_knowledge",
    "get_document": "mcp_knowledge",
    "create_credit_request": "mcp_actions",
}


class AuthError(Exception):
    """Token thiếu/sai/hết hạn (401)."""


class Forbidden(Exception):
    """Token hợp lệ nhưng vai trò không đủ quyền (403)."""


def _secret() -> str:
    secret = os.environ.get("JWT_SECRET", "")
    if len(secret) < 16:
        raise RuntimeError("JWT_SECRET chưa đặt hoặc quá ngắn")
    return secret


def issue(sub: str, role: str, ttl: int = 3600) -> str:
    if role not in ROLES:
        raise ValueError(f"vai trò không hợp lệ: {role}")
    now = int(time.time())
    claims = {"iss": ISSUER, "sub": sub, "role": role, "iat": now, "exp": now + ttl}
    return jwt.encode(claims, _secret(), algorithm=ALGORITHM)


def verify(token: str | None) -> dict:
    if not token:
        raise AuthError("thiếu bearer token")
    try:
        claims = jwt.decode(
            token,
            _secret(),
            algorithms=[ALGORITHM],  # cố định: không nhận "none" hay thuật toán khác
            issuer=ISSUER,
            options={"require": ["exp", "iat", "sub", "role", "iss"]},
        )
    except jwt.InvalidTokenError as exc:
        raise AuthError(f"token không hợp lệ: {type(exc).__name__}") from exc
    if claims.get("role") not in ROLES:
        raise Forbidden("vai trò không xác định")
    return claims


def bearer(header_value: str | None) -> str | None:
    if not header_value:
        return None
    scheme, _, token = header_value.partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        return None
    return token.strip()


def check_tool(role: str, tool: str) -> None:
    allowed = TOOL_ROLES.get(tool)
    if allowed is None:
        raise KeyError(tool)
    if role not in allowed:
        raise Forbidden(f"vai trò '{role}' không được dùng công cụ '{tool}'")


def allowed_min_roles(role: str) -> list[str]:
    """Các giá trị min_role mà vai trò này được thấy (dùng trong filter Qdrant)."""
    rank = ROLE_RANK.get(role, 0)
    return [r for r in DOC_ROLES if ROLE_RANK[r] <= rank]


def same_secret(given: str | None, expected: str) -> bool:
    """So sánh token tĩnh trong thời gian hằng."""
    if not given or not expected:
        return False
    return hmac.compare_digest(given.encode(), expected.encode())
