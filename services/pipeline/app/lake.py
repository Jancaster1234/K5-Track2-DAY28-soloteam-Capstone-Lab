"""Truy cập lakehouse: bảng Delta và object JSON trong bucket `lake` trên MinIO.

Trạng thái pipeline CHỈ nằm ở đây (không ở bộ nhớ tiến trình, không ở Airflow).
"""
from __future__ import annotations

import hashlib
import io
import json
import os
from typing import Any

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError
from minio import Minio
from minio.error import S3Error

BUCKET = os.environ.get("LAKE_BUCKET", "lake")
_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
_USER = os.environ.get("MINIO_ROOT_USER", "")
_PASSWORD = os.environ.get("MINIO_ROOT_PASSWORD", "")

STORAGE = {
    "AWS_ENDPOINT_URL": _ENDPOINT,
    "AWS_ACCESS_KEY_ID": _USER,
    "AWS_SECRET_ACCESS_KEY": _PASSWORD,
    "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}

_minio: Minio | None = None


def s3() -> Minio:
    global _minio
    if _minio is None:
        host = _ENDPOINT.split("://", 1)[-1]
        _minio = Minio(host, access_key=_USER, secret_key=_PASSWORD, secure=_ENDPOINT.startswith("https"))
    return _minio


def uri(path: str) -> str:
    return f"s3://{BUCKET}/{path}"


# ---------- Delta ----------

def delta(path: str, version: int | None = None) -> DeltaTable | None:
    try:
        if version is None:
            return DeltaTable(uri(path), storage_options=STORAGE)
        return DeltaTable(uri(path), version=version, storage_options=STORAGE)
    except TableNotFoundError:
        return None


def read(path: str, version: int | None = None) -> pa.Table | None:
    dt = delta(path, version)
    if dt is None:
        return None
    return dt.to_pyarrow_table()


def version_of(path: str) -> int | None:
    dt = delta(path)
    return None if dt is None else dt.version()


def append(path: str, table: pa.Table) -> int:
    write_deltalake(uri(path), table, mode="append", storage_options=STORAGE)
    return version_of(path)  # type: ignore[return-value]


def overwrite(path: str, table: pa.Table) -> int:
    write_deltalake(uri(path), table, mode="overwrite", schema_mode="overwrite", storage_options=STORAGE)
    return version_of(path)  # type: ignore[return-value]


def table_hash(table: pa.Table | None, sort_by: str) -> str:
    """Băm nội dung bảng (sắp theo khóa) để biết có thay đổi thật hay không."""
    if table is None:
        return "none"
    if table.num_rows:
        table = table.sort_by(sort_by)
    h = hashlib.sha256()
    h.update(",".join(table.column_names).encode())
    for batch in table.to_batches():
        h.update(json.dumps(batch.to_pylist(), ensure_ascii=False, sort_keys=True, default=str).encode())
    return h.hexdigest()


def overwrite_if_changed(path: str, table: pa.Table, sort_by: str) -> tuple[bool, int]:
    current = read(path)
    if current is not None and table_hash(current, sort_by) == table_hash(table, sort_by):
        return False, version_of(path)  # type: ignore[return-value]
    return True, overwrite(path, table)


# ---------- JSON objects ----------

def put_json(key: str, obj: Any) -> None:
    data = json.dumps(obj, ensure_ascii=False, indent=2, default=str).encode("utf-8")
    s3().put_object(BUCKET, key, io.BytesIO(data), len(data), content_type="application/json")


def get_json(key: str) -> Any | None:
    try:
        resp = s3().get_object(BUCKET, key)
    except S3Error as exc:
        if exc.code in ("NoSuchKey", "NoSuchBucket"):
            return None
        raise
    try:
        return json.loads(resp.read())
    finally:
        resp.close()
        resp.release_conn()


def list_keys(prefix: str) -> list[str]:
    return sorted(o.object_name for o in s3().list_objects(BUCKET, prefix=prefix, recursive=True))
