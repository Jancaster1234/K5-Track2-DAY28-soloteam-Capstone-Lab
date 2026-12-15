"""Đồng bộ silver/documents -> Qdrant collection `docs` (embed qua LiteLLM alias `embed`)."""
from __future__ import annotations

import hashlib
import os

import httpx

QDRANT = os.environ.get("QDRANT_URL", "http://qdrant:6333")
QDRANT_KEY = os.environ.get("QDRANT_API_KEY", "")
LITELLM = os.environ.get("LITELLM_URL", "http://litellm:4000")
LITELLM_KEY = os.environ.get("LITELLM_KEY_PIPELINE", "")
COLLECTION = "docs"
DIM = 384
BATCH = 16


def point_id(doc_id: str) -> int:
    return int(hashlib.sha256(doc_id.encode()).hexdigest()[:15], 16)


def embed_text(doc: dict) -> str:
    return f"{doc['title']}\n{doc['content']}"[:1500]


def embed(texts: list[str]) -> list[list[float]]:
    limit = 1500
    while True:
        r = httpx.post(f"{LITELLM}/v1/embeddings", headers={"Authorization": f"Bearer {LITELLM_KEY}"},
                       json={"model": "embed", "input": [t[:limit] for t in texts]}, timeout=120)
        if r.status_code == 400 and limit > 200:  # quá max_model_len (512 token): cắt ngắn rồi thử lại
            limit //= 2
            continue
        r.raise_for_status()
        break
    data = sorted(r.json()["data"], key=lambda d: d["index"])
    vecs = [d["embedding"] for d in data]
    for v in vecs:
        if len(v) != DIM:
            raise RuntimeError(f"embedding sai số chiều: {len(v)} != {DIM}")
    return vecs


def _q(method: str, path: str, **kw) -> dict:
    r = httpx.request(method, f"{QDRANT}{path}", headers={"api-key": QDRANT_KEY}, timeout=60, **kw)
    if r.status_code >= 400:
        raise RuntimeError(f"Qdrant {method} {path}: {r.status_code} {r.text[:300]}")
    return r.json()


def ensure_collection() -> None:
    r = httpx.get(f"{QDRANT}/collections/{COLLECTION}", headers={"api-key": QDRANT_KEY}, timeout=30)
    if r.status_code == 404:
        _q("PUT", f"/collections/{COLLECTION}", json={"vectors": {"size": DIM, "distance": "Cosine"}})
    elif r.status_code >= 400:
        raise RuntimeError(f"Qdrant: {r.status_code} {r.text[:200]}")
    for field in ("doc_id", "category", "min_role"):
        _q("PUT", f"/collections/{COLLECTION}/index?wait=true",
           json={"field_name": field, "field_schema": "keyword"})


def existing() -> dict[str, str]:
    out, offset = {}, None
    while True:
        body = {"limit": 256, "with_payload": ["doc_id", "revision"], "with_vector": False}
        if offset is not None:
            body["offset"] = offset
        res = _q("POST", f"/collections/{COLLECTION}/points/scroll", json=body)["result"]
        for p in res["points"]:
            out[p["payload"]["doc_id"]] = p["payload"].get("revision", "")
        offset = res.get("next_page_offset")
        if offset is None:
            return out


def sync(docs: list[dict]) -> dict:
    ensure_collection()
    have = existing()
    todo = [d for d in docs if have.get(d["doc_id"]) != d["revision"]]
    for i in range(0, len(todo), BATCH):
        chunk = todo[i:i + BATCH]
        vecs = embed([embed_text(d) for d in chunk])
        points = [{"id": point_id(d["doc_id"]), "vector": v, "payload": dict(d)} for d, v in zip(chunk, vecs)]
        _q("PUT", f"/collections/{COLLECTION}/points?wait=true", json={"points": points})
    keep = {d["doc_id"] for d in docs}
    stale = [point_id(doc_id) for doc_id in have if doc_id not in keep]
    if stale:
        _q("POST", f"/collections/{COLLECTION}/points/delete?wait=true", json={"points": stale})
    return {"changed": bool(todo or stale), "embedded": len(todo), "deleted": len(stale), "points": len(docs)}
