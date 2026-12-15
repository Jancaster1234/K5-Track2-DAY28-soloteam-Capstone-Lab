"""Khởi tạo một lần (idempotent): bucket MinIO và virtual key LiteLLM có ngân sách.

    python -m app.init_platform minio
    python -m app.init_platform litellm
"""
from __future__ import annotations

import os
import sys
import time

import httpx

from . import lake


def init_minio() -> None:
    client = lake.s3()
    for _ in range(60):
        try:
            client.list_buckets()
            break
        except Exception:  # noqa: BLE001
            time.sleep(2)
    for bucket in ("lake", "artifacts", "langfuse"):
        if not client.bucket_exists(bucket):
            client.make_bucket(bucket)
            print(f"minio: tạo bucket {bucket}")
        else:
            print(f"minio: bucket {bucket} đã có")


MCP_SERVERS = ["mcp_data", "mcp_knowledge", "mcp_actions"]
# (biến môi trường chứa key, alias, ngân sách USD, model được phép, MCP server được phép)
KEYS = [
    ("LITELLM_KEY_AGENT", "agent-api", 1.0, ["llm", "embed"], MCP_SERVERS),
    ("LITELLM_KEY_RESEARCH", "research-agent", 0.5, ["llm"], []),
    ("LITELLM_KEY_PIPELINE", "pipeline", 0.1, ["embed"], []),
    ("LITELLM_KEY_KNOWLEDGE", "mcp-knowledge", 0.1, ["embed"], []),
]


def init_litellm() -> None:
    base = os.environ.get("LITELLM_URL", "http://litellm:4000")
    master = os.environ["LITELLM_MASTER_KEY"]
    h = {"Authorization": f"Bearer {master}"}
    for _ in range(90):
        try:
            if httpx.get(f"{base}/health/readiness", timeout=5).status_code == 200:
                break
        except httpx.HTTPError:
            pass
        time.sleep(2)
    else:
        sys.exit("litellm chưa sẵn sàng")
    for env, alias, budget, models, mcp in KEYS:
        key = os.environ[env]
        body = {"key": key, "key_alias": alias, "max_budget": budget, "models": models,
                "metadata": {"service": alias}, "object_permission": {"mcp_servers": mcp}}
        info = httpx.get(f"{base}/key/info", params={"key": key}, headers=h, timeout=30)
        if info.status_code == 200 and info.json().get("info"):
            r = httpx.post(f"{base}/key/update", json=body, headers=h, timeout=30)  # đồng bộ quyền/ngân sách
            print(f"litellm: key {alias} đã có, cập nhật -> HTTP {r.status_code}")
            continue
        r = httpx.post(f"{base}/key/generate", json=body, headers=h, timeout=30)
        if r.status_code >= 400:
            sys.exit(f"litellm: tạo key {alias} lỗi {r.status_code}: {r.text[:300]}")
        print(f"litellm: tạo key {alias} (ngân sách {budget} USD, model {models})")


if __name__ == "__main__":
    {"minio": init_minio, "litellm": init_litellm}[sys.argv[1]]()
