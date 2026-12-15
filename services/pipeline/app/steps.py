"""Các bước pipeline: idempotent, trạng thái chỉ nằm trong Delta/MinIO, bao bởi lineage START/COMPLETE/FAIL."""
from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import psycopg
import pyarrow as pa
import yaml
from confluent_kafka import Consumer, KafkaError, TopicPartition

from . import lake, lineage, metrics

log = logging.getLogger("pipeline.steps")

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
CONTRACT_DIR = Path(os.environ.get("CONTRACT_DIR", "/app/contracts"))

# topic -> (bảng silver, tiền tố khóa)
TOPICS = {
    "vin.crm.accounts": ("accounts", "C"),
    "vin.erp.orders": ("orders", "O"),
    "vin.erp.credit_requests": ("credit_requests", "R"),
}
BRONZE = "bronze/cdc"
BRONZE_QUARANTINE = "bronze/quarantine"
MAX_BATCH = int(os.environ.get("BRONZE_MAX_BATCH", "50000"))

BRONZE_SCHEMA = pa.schema([
    ("topic", pa.string()), ("kpartition", pa.int32()), ("offset_id", pa.int64()), ("key_id", pa.string()),
    ("op", pa.string()), ("after_json", pa.string()), ("source_ms", pa.int64()), ("ingested_ms", pa.int64()),
    ("run_id", pa.string()),
])
QUARANTINE_SCHEMA = BRONZE_SCHEMA.append(pa.field("reason", pa.string())).append(pa.field("raw", pa.string()))

SILVER_SQL = {
    "accounts": """
        json_extract_string(after_json, '$.id')                       AS id,
        json_extract_string(after_json, '$.display_name')             AS display_name,
        json_extract_string(after_json, '$.region')                   AS region,
        json_extract_string(after_json, '$.segment')                  AS segment,
        json_extract_string(after_json, '$.status')                   AS status,
        TRY_CAST(json_extract(after_json, '$.credit_vnd') AS BIGINT)  AS credit_vnd,
        json_extract_string(after_json, '$.updated_at')               AS updated_at""",
    "orders": """
        json_extract_string(after_json, '$.id')                       AS id,
        json_extract_string(after_json, '$.account_id')               AS account_id,
        TRY_CAST(json_extract(after_json, '$.amount_vnd') AS BIGINT)  AS amount_vnd,
        json_extract_string(after_json, '$.status')                   AS status,
        json_extract_string(after_json, '$.updated_at')               AS updated_at""",
    "credit_requests": """
        json_extract_string(after_json, '$.id')                         AS id,
        json_extract_string(after_json, '$.account_id')                 AS account_id,
        TRY_CAST(json_extract(after_json, '$.requested_vnd') AS BIGINT) AS requested_vnd,
        json_extract_string(after_json, '$.reason')                     AS reason,
        json_extract_string(after_json, '$.status')                     AS status,
        json_extract_string(after_json, '$.idempotency_key')            AS idempotency_key,
        json_extract_string(after_json, '$.created_by')                 AS created_by,
        json_extract_string(after_json, '$.updated_at')                 AS updated_at""",
}
SILVER_TABLES = list(SILVER_SQL)


class ContractViolation(Exception):
    def __init__(self, payload: dict):
        super().__init__(payload.get("message", "contract violation"))
        self.payload = payload


class Conflict(Exception):
    pass


def _now_ms() -> int:
    return int(time.time() * 1000)


def _today() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d")


# ======================= BRONZE (CDC) =======================

def _processed_offsets() -> dict[tuple[str, int], int]:
    """Offset lớn nhất đã xử lý mỗi (topic, partition): nguồn sự thật nằm trong chính bronze + quarantine."""
    done: dict[tuple[str, int], int] = {}
    for path in (BRONZE, BRONZE_QUARANTINE):
        dt = lake.delta(path)
        if dt is None:
            continue
        tbl = dt.to_pyarrow_table(columns=["topic", "kpartition", "offset_id"])
        if tbl.num_rows == 0:
            continue
        rows = duckdb.sql("SELECT topic, kpartition, max(offset_id) FROM tbl GROUP BY 1, 2").fetchall()
        for topic, part, off in rows:
            done[(topic, part)] = max(done.get((topic, part), -1), off)
    return done


def _parse(msg, prefix: str) -> tuple[dict, str | None]:
    """Chuẩn hóa 1 bản ghi Kafka thành dòng bronze; trả (dòng, lý_do_lỗi|None)."""
    raw_key = msg.key()
    raw_val = msg.value()
    row = {"topic": msg.topic(), "kpartition": msg.partition(), "offset_id": msg.offset(), "key_id": None,
           "op": None, "after_json": None, "source_ms": None, "ingested_ms": _now_ms(), "run_id": ""}
    try:
        key = json.loads(raw_key) if raw_key else None
    except ValueError:
        return row, "key không phải JSON"
    key_id = key.get("id") if isinstance(key, dict) else None
    if raw_val is None:
        row.update(key_id=key_id, op="t")  # tombstone sau delete: ghi lại để tiến offset, Silver bỏ qua
    else:
        try:
            env = json.loads(raw_val)
        except ValueError:
            return row, "value không phải JSON"
        if not isinstance(env, dict):
            return row, "envelope không phải object"
        op = env.get("op")
        after = env.get("after")
        before = env.get("before")
        if key_id is None:
            key_id = (after or before or {}).get("id") if isinstance(after or before, dict) else None
        src = env.get("source") or {}
        row.update(key_id=key_id, op=op, source_ms=src.get("ts_ms") or env.get("ts_ms"),
                   after_json=json.dumps(after, ensure_ascii=False) if after is not None else None)
        if op not in ("c", "u", "d", "r"):
            return row, f"op không hợp lệ: {op!r}"
        if op in ("c", "u", "r"):
            if not isinstance(after, dict):
                return row, "thiếu after"
            if after.get("id") != key_id:
                return row, "after.id khác khóa"
    if not isinstance(key_id, str) or not re.fullmatch(rf"{prefix}-[0-9]+", key_id):
        return row, f"khóa sai dạng {prefix}-<số>: {key_id!r}"
    return row, None


CDC_SLOT = os.environ.get("CDC_SLOT", "day28_slot")


def cdc_watchdog() -> dict | None:
    """Tự phục hồi CDC: sau khi Kafka gián đoạn, Kafka Connect khởi động lại task Debezium nhưng replication
    connection của task CŨ vẫn giữ slot ("replication slot is active for PID ...") -> CDC đứng yên dù connector
    báo RUNNING. Dấu hiệu bền: mỗi lần task khởi động, Debezium mở kết nối JDBC mới; lúc bình thường kết nối
    mới nhất của `cdc` mở cùng lúc với walsender giữ slot. Nếu có kết nối `cdc` mới hơn walsender giữ slot
    quá 60s -> walsender đó thuộc task đã chết -> kết thúc nó (pg_signal_backend) để task mới chiếm slot."""
    try:
        with _ingest_conn() as conn:
            row = conn.execute(
                "SELECT s.active_pid, extract(epoch FROM a.backend_start) FROM pg_replication_slots s "
                "JOIN pg_stat_activity a ON a.pid = s.active_pid WHERE s.slot_name = %s", [CDC_SLOT]).fetchone()
            if not row:
                return None
            holder, holder_start = row
            newest = conn.execute(
                "SELECT max(extract(epoch FROM backend_start)) FROM pg_stat_activity "
                "WHERE usename = 'cdc' AND pid <> %s", [holder]).fetchone()[0]
            if newest is None or newest - holder_start < 60:
                return None
            conn.execute("SELECT pg_terminate_backend(%s)", [holder])
            metrics.CDC_HEALS.inc()
            log.warning("CDC watchdog: slot %s bị walsender %s của task cũ giữ (kết nối cdc mới hơn %.0fs) "
                        "-> đã kết thúc để Debezium chiếm lại slot", CDC_SLOT, holder, newest - holder_start)
            return {"terminated_pid": holder}
    except Exception as exc:  # noqa: BLE001 - watchdog không được làm hỏng bước bronze
        log.warning("CDC watchdog lỗi: %s", exc)
        return None


def step_bronze(run_id: str) -> dict:
    cdc_watchdog()  # tự phục hồi CDC trước khi đọc Kafka
    done = _processed_offsets()
    consumer = Consumer({
        "bootstrap.servers": KAFKA, "group.id": "day28-bronze", "enable.auto.commit": False,
        "auto.offset.reset": "earliest", "enable.partition.eof": True, "session.timeout.ms": 10000,
    })
    good: list[dict] = []
    bad: list[dict] = []
    try:
        md = consumer.list_topics(timeout=10)
        assignments, end = [], {}
        for topic in TOPICS:
            if topic not in md.topics:
                continue
            for part in md.topics[topic].partitions:
                lo, hi = consumer.get_watermark_offsets(TopicPartition(topic, part), timeout=10)
                start = max(done.get((topic, part), -1) + 1, lo)
                if start < hi:
                    assignments.append(TopicPartition(topic, part, start))
                    end[(topic, part)] = hi
        if assignments:
            consumer.assign(assignments)
            deadline = time.time() + 45
            while end and time.time() < deadline and len(good) + len(bad) < MAX_BATCH:
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                tp = (msg.topic(), msg.partition())
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        end.pop(tp, None)
                        continue
                    raise RuntimeError(f"Kafka: {msg.error()}")
                if msg.offset() <= done.get(tp, -1):
                    continue  # đã xử lý (phòng thủ thêm)
                row, err = _parse(msg, TOPICS[msg.topic()][1])
                row["run_id"] = run_id
                if err:
                    row["reason"] = err
                    row["raw"] = (msg.value() or b"")[:4000].decode("utf-8", "replace")
                    bad.append(row)
                else:
                    good.append(row)
                if tp in end and msg.offset() >= end[tp] - 1:
                    end.pop(tp)
    finally:
        consumer.close()

    if bad:
        lake.append(BRONZE_QUARANTINE, pa.Table.from_pylist(bad, schema=QUARANTINE_SCHEMA))
        metrics.CONTRACT_FAILURES.labels(stage="bronze_envelope").inc(len(bad))
    if not good:
        # Không có sự kiện mới, nhưng nếu lượt trước hỏng giữa chừng (Silver/Gold còn tụt sau Bronze)
        # thì vẫn cho DAG chạy tiếp để hệ tự hồi phục.
        pending = _downstream_pending()
        return {"changed": pending, "rows": 0, "quarantined": len(bad), "catching_up": pending}

    version = lake.append(BRONZE, pa.Table.from_pylist(good, schema=BRONZE_SCHEMA))
    latest = max(good, key=lambda r: r["source_ms"] or 0)
    delay = None
    if latest["source_ms"]:
        delay = max(0.0, (latest["ingested_ms"] - latest["source_ms"]) / 1000)
        metrics.CDC_DELAY.set(delay)
    lake.put_json("state/cdc.json", {"last_source_ms": latest["source_ms"], "last_ingested_ms": latest["ingested_ms"],
                                     "cdc_delay_seconds": delay, "bronze_version": version})
    by_topic: dict[str, int] = {}
    for r in good:
        by_topic[r["topic"]] = by_topic.get(r["topic"], 0) + 1
    return {"changed": True, "rows": len(good), "quarantined": len(bad), "by_topic": by_topic,
            "bronze_version": version, "cdc_delay_seconds": delay,
            "_outputs": {BRONZE: len(good)}}


def _downstream_pending() -> bool:
    bv = lake.version_of(BRONZE)
    if bv is None:
        return False
    if (lake.get_json("state/silver.json") or {}).get("bronze_version") != bv:
        return True
    sv = silver_versions()
    contract = lake.get_json("contracts/latest.json") or {}
    if contract.get("silver_versions") != sv:
        return True          # contract chưa chạy trên Silver hiện tại
    if not contract.get("ok"):
        return False         # đã biết vi phạm: chờ nguồn sửa, không chạy lại vô ích
    return (lake.get_json("manifests/latest.json") or {}).get("silver_versions") != sv


# ======================= SILVER =======================

def silver_versions() -> dict[str, int | None]:
    return {t: lake.version_of(f"silver/{t}") for t in SILVER_TABLES}


def step_silver(run_id: str) -> dict:
    dt = lake.delta(BRONZE)
    if dt is None:
        raise Conflict("chưa có bronze/cdc")
    bronze_version = dt.version()
    bronze = dt.to_pyarrow_table()
    con = duckdb.connect()
    con.register("bronze", bronze)
    changed_any, out, versions = False, {}, {}
    for topic, (table, _) in TOPICS.items():
        sql = f"""
            WITH ranked AS (
              SELECT *, row_number() OVER (PARTITION BY key_id ORDER BY offset_id DESC) AS rn
              FROM bronze WHERE topic = '{topic}' AND op <> 't'
            )
            SELECT {SILVER_SQL[table]} FROM ranked WHERE rn = 1 AND op <> 'd' ORDER BY 1"""
        tbl = con.execute(sql).to_arrow_table()
        changed, version = lake.overwrite_if_changed(f"silver/{table}", tbl, "id")
        changed_any |= changed
        out[f"silver/{table}"] = tbl.num_rows
        versions[table] = version
        metrics.ROWS.labels(table=f"silver/{table}").set(tbl.num_rows)
    lake.put_json("state/silver.json", {"bronze_version": bronze_version, "silver_versions": versions})
    return {"changed": changed_any, "silver_versions": versions, "rows": out, "_outputs": out,
            "_inputs": [BRONZE]}


# ======================= CONTRACT =======================

def _run_contract(contract_file: str, tables: dict[str, pa.Table], run_id: str, latest_key: str,
                  versions: dict) -> dict:
    spec = yaml.safe_load((CONTRACT_DIR / contract_file).read_text(encoding="utf-8"))
    con = duckdb.connect()
    for name, tbl in tables.items():
        con.register(name, tbl)
    caps = spec.get("segment_caps") or {}
    con.execute("CREATE TABLE segment_caps(segment VARCHAR, cap_vnd BIGINT)")
    for seg, cap in caps.items():
        con.execute("INSERT INTO segment_caps VALUES (?, ?)", [seg, int(cap)])

    results, failed = [], []
    for ds in spec["schema"]:
        for check in ds.get("quality", []):
            n = int(con.execute(check["query"]).fetchone()[0] or 0)
            res = {"dataset": ds["name"], "check": check["name"], "violations": n}
            results.append(res)
            if n > 0:
                sample = []
                if check.get("rows"):
                    sample = con.execute(check["rows"] + " LIMIT 100").to_arrow_table().to_pylist()
                failed.append({**res, "rows": sample})
    ts = datetime.now(timezone.utc)
    report = {"contract": spec["id"], "version": spec.get("version"), "airflow_run_id": run_id,
              "checked_at": ts.isoformat(), "ok": not failed, "checks": len(results),
              "failed": [{k: v for k, v in f.items() if k != "rows"} for f in failed],
              "results": results, "silver_versions": versions}
    stamp = f"{_today()}/{_now_ms():013d}"
    lake.put_json(f"contracts/reports/{stamp}-{spec['id']}.json", report)
    lake.put_json(latest_key, report)
    if failed:
        lake.put_json(f"contracts/quarantine/{stamp}-{spec['id']}.json",
                      {"airflow_run_id": run_id, "checked_at": ts.isoformat(), "failed": failed})
        q_rows = [{"contract": spec["id"], "dataset": f["dataset"], "check": f["check"], "row_json":
                   json.dumps(r, ensure_ascii=False, default=str), "airflow_run_id": run_id,
                   "checked_at": ts.isoformat()} for f in failed for r in (f["rows"] or [{}])]
        lake.append("quarantine/contract", pa.Table.from_pylist(q_rows))
        metrics.CONTRACT_FAILURES.labels(stage=spec["id"]).inc(len(failed))
        raise ContractViolation({"message": f"Vi phạm hợp đồng dữ liệu: {len(failed)} kiểm tra không đạt",
                                 "failed": report["failed"], "checks": len(results)})
    return {"ok": True, "checks": len(results), "changed": True}


def step_contract(run_id: str) -> dict:
    versions = silver_versions()
    tables = {t: lake.read(f"silver/{t}", versions[t]) for t in SILVER_TABLES}
    if any(v is None for v in tables.values()):
        raise Conflict("Silver chưa đủ bảng")
    res = _run_contract("silver.yaml", tables, run_id, "contracts/latest.json", versions)
    res["_inputs"] = [f"silver/{t}" for t in SILVER_TABLES]
    return res


# ======================= GOLD =======================

# Định nghĩa (docs/DEFINITIONS.md): đơn "xác nhận" = status IN ('confirmed','paid');
# yêu cầu "mở" = status = 'submitted'.
GOLD_FACTS_SQL = """
SELECT a.id AS account_id, a.display_name, a.region, a.segment, a.status, a.credit_vnd,
       CAST(COALESCE(o.total_orders, 0) AS INTEGER)         AS total_orders,
       CAST(COALESCE(o.confirmed_orders, 0) AS INTEGER)     AS confirmed_orders,
       CAST(COALESCE(o.confirmed_total_vnd, 0) AS BIGINT)   AS confirmed_total_vnd,
       CAST(COALESCE(o.paid_orders, 0) AS INTEGER)          AS paid_orders,
       CAST(COALESCE(r.open_requests, 0) AS INTEGER)        AS open_requests,
       CAST(COALESCE(r.open_requested_vnd, 0) AS BIGINT)    AS open_requested_vnd
FROM accounts a
LEFT JOIN (
  SELECT account_id, count(*) AS total_orders,
         count(*) FILTER (WHERE status IN ('confirmed','paid'))            AS confirmed_orders,
         sum(amount_vnd) FILTER (WHERE status IN ('confirmed','paid'))     AS confirmed_total_vnd,
         count(*) FILTER (WHERE status = 'paid')                           AS paid_orders
  FROM orders GROUP BY account_id) o ON o.account_id = a.id
LEFT JOIN (
  SELECT account_id, count(*) FILTER (WHERE status = 'submitted')          AS open_requests,
         sum(requested_vnd) FILTER (WHERE status = 'submitted')            AS open_requested_vnd
  FROM credit_requests GROUP BY account_id) r ON r.account_id = a.id
ORDER BY a.id
"""

GOLD_REGION_SQL = """
SELECT region,
       CAST(count(*) AS INTEGER)                                     AS accounts,
       CAST(count(*) FILTER (WHERE status = 'active') AS INTEGER)    AS active_accounts,
       CAST(sum(credit_vnd) AS BIGINT)                               AS total_credit_vnd,
       CAST(sum(confirmed_orders) AS INTEGER)                        AS confirmed_orders,
       CAST(sum(confirmed_total_vnd) AS BIGINT)                      AS confirmed_total_vnd,
       CAST(sum(open_requests) AS INTEGER)                           AS open_requests
FROM facts GROUP BY region ORDER BY region
"""


def step_gold(run_id: str) -> dict:
    versions = silver_versions()
    latest = lake.get_json("contracts/latest.json")
    if not latest or not latest.get("ok") or latest.get("silver_versions") != versions:
        raise Conflict("Silver hiện tại chưa qua contract: không tính Gold")
    con = duckdb.connect()
    for t in SILVER_TABLES:
        con.register(t, lake.read(f"silver/{t}", versions[t]))
    facts = con.execute(GOLD_FACTS_SQL).to_arrow_table()
    con.register("facts", facts)
    region = con.execute(GOLD_REGION_SQL).to_arrow_table()
    c1, v1 = lake.overwrite_if_changed("gold/account_facts", facts, "account_id")
    c2, v2 = lake.overwrite_if_changed("gold/region_summary", region, "region")
    metrics.ROWS.labels(table="gold/account_facts").set(facts.num_rows)
    return {"changed": c1 or c2, "gold_version": v1, "region_summary_version": v2,
            "rows": {"gold/account_facts": facts.num_rows, "gold/region_summary": region.num_rows},
            "_inputs": [f"silver/{t}" for t in SILVER_TABLES],
            "_outputs": {"gold/account_facts": facts.num_rows, "gold/region_summary": region.num_rows}}


# ======================= PUBLISH =======================

SERVING_COLS = ["account_id", "display_name", "region", "segment", "status", "credit_vnd", "total_orders",
                "confirmed_orders", "confirmed_total_vnd", "paid_orders", "open_requests", "open_requested_vnd"]


def _ingest_conn() -> psycopg.Connection:
    return psycopg.connect(host=os.environ.get("PG_HOST", "postgres"), dbname="capstone", user="ingest",
                           password=os.environ["INGEST_DB_PASSWORD"], connect_timeout=10)


def step_publish(run_id: str) -> dict:
    v = lake.version_of("gold/account_facts")
    rv = lake.version_of("gold/region_summary")
    if v is None:
        raise Conflict("chưa có Gold")
    current = lake.get_json("manifests/latest.json") or {}
    if current.get("gold_version") == v and current.get("region_summary_version") == rv:
        sv = silver_versions()
        if current.get("silver_versions") != sv:  # Silver đổi nhưng Gold không đổi: ghi nhận đã bắt kịp
            current["silver_versions"] = sv
            lake.put_json("manifests/latest.json", current)
        metrics.GOLD_VERSION.set(v)
        return {"changed": False, "gold_version": v}
    facts = lake.read("gold/account_facts", v).to_pylist()
    now = datetime.now(timezone.utc)
    with _ingest_conn() as conn:
        with conn.transaction():
            conn.execute("DELETE FROM serving.account_features")
            with conn.cursor().copy(
                    f"COPY serving.account_features ({', '.join(SERVING_COLS)}, gold_version, published_at) "
                    "FROM STDIN") as cp:
                for r in facts:
                    cp.write_row([r[c] for c in SERVING_COLS] + [v, now])
    cdc = lake.get_json("state/cdc.json") or {}
    manifest = {"gold_version": v, "region_summary_version": rv, "published_at": now.isoformat(),
                "published_ms": int(now.timestamp() * 1000), "rows": len(facts),
                "cdc_delay_seconds": cdc.get("cdc_delay_seconds"), "airflow_run_id": run_id,
                "silver_versions": silver_versions()}
    lake.put_json(f"manifests/history/{v:08d}.json", manifest)
    lake.put_json("manifests/latest.json", manifest)
    metrics.set_publication(manifest)
    return {"changed": True, "gold_version": v, "rows": len(facts), "published_at": manifest["published_at"],
            "_inputs": ["gold/account_facts"], "_outputs": {"serving.account_features": len(facts),
                                                            "manifests/latest.json": 1}}


# ======================= DOCUMENTS =======================

DOCS_DIR = Path(os.environ.get("DOCS_DIR", "/data/docs"))
DOC_BRONZE = "bronze/documents"
DOC_SCHEMA = pa.schema([("doc_id", pa.string()), ("revision", pa.string()), ("op", pa.string()),
                        ("doc_json", pa.string()), ("source_file", pa.string()), ("ingested_ms", pa.int64()),
                        ("run_id", pa.string())])


def _load_source_docs() -> tuple[list[tuple[dict, str]], list[dict]]:
    docs, bad = [], []
    for f in sorted(DOCS_DIR.glob("*.json")):
        data = json.loads(f.read_text(encoding="utf-8"))
        items = data.get("documents", []) if isinstance(data, dict) else data
        for d in items:
            if isinstance(d, dict) and isinstance(d.get("id"), str) and d["id"].strip():
                docs.append((d, f.name))
            else:
                bad.append({"source_file": f.name, "item": d})
    return docs, bad


def _doc_state() -> dict[str, tuple[str, str]]:
    tbl = lake.read(DOC_BRONZE)
    if tbl is None or tbl.num_rows == 0:
        return {}
    rows = duckdb.sql("""SELECT doc_id, revision, op FROM (
        SELECT *, row_number() OVER (PARTITION BY doc_id ORDER BY ingested_ms DESC) rn FROM tbl) WHERE rn = 1
    """).fetchall()
    return {d: (rev, op) for d, rev, op in rows}


def step_docs_bronze(run_id: str) -> dict:
    docs, bad = _load_source_docs()
    state = _doc_state()
    now = _now_ms()
    rows, seen = [], set()
    for d, fname in docs:
        canon = json.dumps(d, ensure_ascii=False, sort_keys=True)
        rev = hashlib.sha256(canon.encode()).hexdigest()[:16]
        seen.add(d["id"])
        if state.get(d["id"]) != (rev, "u"):
            rows.append({"doc_id": d["id"], "revision": rev, "op": "u", "doc_json": canon, "source_file": fname,
                         "ingested_ms": now, "run_id": run_id})
    for doc_id, (rev, op) in state.items():
        if op != "d" and doc_id not in seen:
            rows.append({"doc_id": doc_id, "revision": rev, "op": "d", "doc_json": None, "source_file": None,
                         "ingested_ms": now, "run_id": run_id})
    if bad:
        lake.put_json(f"contracts/quarantine/{_today()}/{now:013d}-documents-envelope.json",
                      {"airflow_run_id": run_id, "items": bad})
    if not rows:
        # Không có bản mới, nhưng nếu lần embed trước chưa xong (vd. vLLM khởi động chậm) thì cho chạy tiếp.
        embedded = (lake.get_json("state/docs_embed.json") or {}).get("silver_version")
        pending = embedded is None or embedded != lake.version_of("silver/documents")
        return {"changed": pending, "rows": 0, "quarantined": len(bad), "embed_pending": pending}
    lake.append(DOC_BRONZE, pa.Table.from_pylist(rows, schema=DOC_SCHEMA))
    return {"changed": True, "rows": len(rows), "quarantined": len(bad), "_outputs": {DOC_BRONZE: len(rows)}}


def step_docs_silver(run_id: str) -> dict:
    tbl = lake.read(DOC_BRONZE)
    if tbl is None:
        raise Conflict("chưa có bronze/documents")
    silver = duckdb.sql("""
        WITH r AS (SELECT *, row_number() OVER (PARTITION BY doc_id ORDER BY ingested_ms DESC) rn FROM tbl)
        SELECT doc_id,
               json_extract_string(doc_json, '$.title')    AS title,
               json_extract_string(doc_json, '$.category') AS category,
               json_extract_string(doc_json, '$.min_role') AS min_role,
               json_extract_string(doc_json, '$.content')  AS content,
               revision
        FROM r WHERE rn = 1 AND op <> 'd' ORDER BY doc_id""").to_arrow_table()
    changed, version = lake.overwrite_if_changed("silver/documents", silver, "doc_id")
    return {"changed": changed, "version": version, "rows": silver.num_rows,
            "_inputs": [DOC_BRONZE], "_outputs": {"silver/documents": silver.num_rows}}


def step_docs_contract(run_id: str) -> dict:
    version = lake.version_of("silver/documents")
    tbl = lake.read("silver/documents", version)
    if tbl is None:
        raise Conflict("chưa có silver/documents")
    res = _run_contract("documents.yaml", {"documents": tbl}, run_id, "contracts/documents_latest.json",
                        {"documents": version})
    res["_inputs"] = ["silver/documents"]
    return res


def step_docs_embed(run_id: str) -> dict:
    from . import vectors  # import muộn: chỉ bước này cần LiteLLM/Qdrant

    version = lake.version_of("silver/documents")
    latest = lake.get_json("contracts/documents_latest.json")
    if not latest or not latest.get("ok") or latest.get("silver_versions") != {"documents": version}:
        raise Conflict("silver/documents hiện tại chưa qua contract")
    docs = lake.read("silver/documents", version).to_pylist()
    res = vectors.sync(docs)
    lake.put_json("state/docs_embed.json", {"silver_version": version, "points": res["points"],
                                            "at": datetime.now(timezone.utc).isoformat()})
    res["_inputs"] = ["silver/documents"]
    res["_outputs"] = {"qdrant/docs": res.get("points", 0)}
    return res


STEPS = {
    "bronze": step_bronze, "silver": step_silver, "contract": step_contract, "gold": step_gold,
    "publish": step_publish, "docs_bronze": step_docs_bronze, "docs_silver": step_docs_silver,
    "docs_contract": step_docs_contract, "docs_embed": step_docs_embed,
}
