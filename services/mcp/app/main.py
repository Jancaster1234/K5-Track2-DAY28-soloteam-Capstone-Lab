"""Chọn MCP server theo biến SERVER (mcp_data | mcp_knowledge | mcp_actions)."""
from __future__ import annotations

import importlib
import os

from day28_common.logs import setup

from .base import build_app

_MODULES = {"mcp_data": "data_server", "mcp_knowledge": "knowledge_server", "mcp_actions": "actions_server"}
SERVER = os.environ.get("SERVER", "mcp_data")
setup(SERVER)
_mod = importlib.import_module(f".{_MODULES[SERVER]}", __package__)
app = build_app(_mod.mcp, SERVER)
