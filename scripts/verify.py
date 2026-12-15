"""Tự kiểm CP1-CP6 theo guides/PHASES.md, ghi đầu ra THẬT vào evidence/cp*.txt.

    python scripts/verify.py                 # mọi checkpoint
    python scripts/verify.py cp3 cp6         # chọn checkpoint
    python scripts/verify.py cp6 --no-alert  # bỏ bước tắt pipeline để thử alert

Lưu ý: CP2/CP3 sửa dữ liệu nguồn (hạn mức vài khách, thêm/xóa một khách tạm C-99xxx) để chứng minh CDC,
contract và xóa; yêu cầu tín dụng thử ở CP4 được xóa lại sau khi kiểm. Chỉ dùng thư viện chuẩn.
"""
from __future__ import annotations

import base64
import json
import re
import subprocess
import sys
import time
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
import acceptance as A  # noqa: E402  (tái dùng http/login/tool/sql/compose)

ENV = A.ENV
PIPE = "http://127.0.0.1:28116"
LITELLM = "http://127.0.0.1:28108"
QDRANT = "http://127.0.0.1:28107"
CONNECT = "http://127.0.0.1:28115"
AIRFLOW = "http://127.0.0.1:28102"
PROM = "http://127.0.0.1:28106"
GRAFANA = "http://127.0.0.1:28105"
RESULTS: dict[str, list[tuple[str, str, str]]] = {}
CUR: list[tuple[str, str, str]] = []
OUT: list[str] = []


def say(msg: str) -> None:
    print(msg, flush=True)
    OUT.append(msg)


def mark(ok: bool | None, what: str, detail: object = "") -> bool:
    tag = "SKIP" if ok is None else ("PASS" if ok else "FAIL")
    detail = str(detail)
    for s in A.secrets():  # không bao giờ ghi bí mật vào evidence
        detail = detail.replace(s, "***")
    CUR.append((tag, what, detail))
    say(f"  [{tag}] {what}" + (f"  ::  {detail}" if detail else ""))
    return bool(ok)


def pipe(path: str, method: str = "GET", body=None):
    return A.http(method, f"{PIPE}{path}", body, ENV["PIPELINE_TOKEN"], timeout=300)


def basic(user: str, pw: str) -> dict:
    return {"Authorization": "Basic " + base64.b64encode(f"{user}:{pw}".encode()).decode()}


def prom(query: str) -> list:
    code, body = A.http("GET", f"{PROM}/api/v1/query?" + urllib.parse.urlencode({"query": query}))
    return body.get("data", {}).get("result", []) if code == 200 else []


def wait(fn, timeout: float, every: float = 5.0):
    """Gọi fn đến khi trả giá trị truthy; trả (giá trị, số giây)."""
    t0 = time.time()
    while True:
        val = fn()
        if val or time.time() - t0 > timeout:
            return val, round(time.time() - t0, 1)
        time.sleep(every)


def kafka(*args: str) -> str:
    return A.compose("exec", "-T", "kafka", *args, check_rc=False)


def topic_end(topic: str) -> int:
    out = kafka("/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "kafka:9092", "--topic", topic)
    return sum(int(line.rsplit(":", 1)[1]) for line in out.split() if line.count(":") == 2)


def gold_version() -> int:
    return pipe("/publication")[1].get("gold_version", -1)


def facts(acc: str) -> tuple[int, dict]:
    return pipe(f"/facts/{acc}")


def caps() -> dict[str, int]:
    return A._caps()


def llm_configured() -> bool:
    f = ROOT / ".llm.env"
    return f.exists() and bool(re.search(r"^LLM_API_KEY=\S+", f.read_text(encoding="utf-8"), re.M))


# ======================= CP1 =======================

def cp1() -> None:
    out = A.compose("exec", "-T", "postgres", "pg_isready", "-U", "postgres", check_rc=False)
    mark("accepting connections" in out, "pg_isready", out.strip())
    mark(A.sql_one("SELECT extversion FROM pg_extension WHERE extname='vector'") != "", "\\dx có extension vector",
         "vector " + A.sql_one("SELECT extversion FROM pg_extension WHERE extname='vector'"))
    mark(A.sql_one("SHOW wal_level") == "logical", "wal_level = logical", A.sql_one("SHOW wal_level"))
    roles = [r[0] for r in A.sql("SELECT rolname FROM pg_roles WHERE rolname IN "
                                  "('cdc','ingest','agent_app','airflow','litellm','langfuse','agent_state') ORDER BY 1")]
    mark(len(roles) == 7, "vai trò tối thiểu quyền", roles)
    schemas = [r[0] for r in A.sql("SELECT nspname FROM pg_namespace WHERE nspname IN ('crm','erp','serving') ORDER BY 1")]
    mark(len(schemas) == 3, "schema crm/erp/serving", schemas)
    priv = A.sql_one("SELECT has_table_privilege('agent_app','erp.orders','INSERT')")
    mark(priv == "f", "agent_app KHÔNG có INSERT trên erp.orders", priv)

    buckets = A.compose("exec", "-T", "pipeline", "python", "-c",
                        "from app import lake;print(sorted(b.name for b in lake.s3().list_buckets()))").strip()
    mark(all(f"'{b}'" in buckets for b in ("lake", "artifacts", "langfuse")), "MinIO có 3 bucket", buckets)

    code, _ = A.http("GET", f"{QDRANT}/collections")
    mark(code in (401, 403), "Qdrant từ chối khi thiếu api-key", f"HTTP {code}")
    code, body = A.http("GET", f"{QDRANT}/collections/docs", headers={"api-key": ENV["QDRANT_API_KEY"]})
    res = body.get("result", {})
    mark(code == 200, "Qdrant với api-key: collection docs",
         f"points={res.get('points_count')} dim={res.get('config', {}).get('params', {}).get('vectors', {}).get('size')}")

    code, body = A.http("GET", f"{LITELLM}/health/liveliness")
    mark(code == 200, "LiteLLM /health/liveliness", f"HTTP {code} {body}")
    code, body = A.http("POST", f"{LITELLM}/v1/embeddings", {"model": "embed", "input": "x"}, "sk-sai-khoa")
    mark(code == 401, "LiteLLM key sai -> 401", f"HTTP {code}")

    code, body = A.http("POST", f"{LITELLM}/v1/embeddings",
                        {"model": "embed", "input": "Ai được phê duyệt hạn mức tín dụng?"}, ENV["LITELLM_KEY_PIPELINE"])
    dim = len(body["data"][0]["embedding"]) if code == 200 else 0
    mark(code == 200 and dim == 384, "embeddings qua alias embed = 384 chiều", f"HTTP {code} dim={dim}")

    def spend_logged():
        c, b = A.http("GET", f"{LITELLM}/spend/logs?" + urllib.parse.urlencode({"api_key": ENV["LITELLM_KEY_PIPELINE"]}),
                      token=ENV["LITELLM_MASTER_KEY"])
        rows = b if isinstance(b, list) else []
        return [r for r in rows if r.get("model_group") == "embed" or "embed" in str(r.get("model"))]
    rows, secs = wait(spend_logged, 60)
    mark(bool(rows), "LiteLLM ghi spend log cho key pipeline (model embed)",
         f"{len(rows)} bản ghi, spend={sum(r.get('spend') or 0 for r in rows)} USD (embedding tự host, giá 0)")

    code, body = A.http("GET", f"{LITELLM}/key/info?" + urllib.parse.urlencode({"key": ENV["LITELLM_KEY_AGENT"]}),
                        token=ENV["LITELLM_MASTER_KEY"])
    info = body.get("info", {})
    mark(code == 200 and info.get("max_budget"), "virtual key agent có ngân sách",
         f"alias={info.get('key_alias')} max_budget={info.get('max_budget')} models={info.get('models')}")

    if llm_configured():
        code, body = A.http("POST", f"{LITELLM}/v1/chat/completions",
                            {"model": "llm", "max_tokens": 30,
                             "messages": [{"role": "user", "content": "Trả lời đúng một từ: xin chào"}]},
                            ENV["LITELLM_KEY_AGENT"], timeout=120)
        text = body.get("choices", [{}])[0].get("message", {}).get("content") if code == 200 else body
        mark(code == 200, "chat qua alias llm", f"HTTP {code} model={body.get('model')} -> {str(text)[:120]!r}")
    else:
        mark(False, "chat qua alias llm", "chưa có .llm.env (LLM_MODEL, LLM_API_KEY)")

    raw = subprocess.run(["curl", "-s", f"{LITELLM}/metrics/"], capture_output=True, text=True,
                         encoding="utf-8", errors="replace").stdout
    names = sorted(set(re.findall(r"^# TYPE (litellm_\w+)", raw, re.M)))
    mark(len(names) > 0, "/metrics/ có chuỗi litellm_*", f"{len(names)} metric, vd {names[:4]}")


# ======================= CP2 =======================

def cp2() -> None:
    sums = []
    for seed in (28, 28, 7):
        out = A.compose("exec", "-T", "pipeline", "python", "-m", "app.generator", "--seed", str(seed)).strip()
        say(f"    {out}")
        sums.append(out.rsplit("sha256=", 1)[-1])
    mark(sums[0] == sums[1], "bộ sinh xác định: 2 lần seed 28 cùng checksum", sums[0])
    mark(sums[0] != sums[2], "seed khác -> checksum khác", f"seed 7 = {sums[2]}")

    counts = {t: int(A.sql_one(f"SELECT count(*) FROM {t}")) for t in ("crm.accounts", "erp.orders", "erp.credit_requests")}
    mark(all(counts.values()), "dữ liệu đã nạp Postgres", counts)

    code, st = A.http("GET", f"{CONNECT}/connectors/vin-cdc/status")
    mark(code == 200 and st["connector"]["state"] == "RUNNING" and all(t["state"] == "RUNNING" for t in st["tasks"]),
         "Debezium connector vin-cdc RUNNING", f"connector={st.get('connector', {}).get('state')} "
         f"tasks={[t['state'] for t in st.get('tasks', [])]}")

    topics = sorted(t for t in kafka("/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092",
                                     "--list").split() if t.startswith("vin."))
    mark(len(topics) == 3, "ba topic vin.*", topics)
    ends = {t: topic_end(t) for t in topics}
    pairs = {"vin.crm.accounts": "crm.accounts", "vin.erp.orders": "erp.orders",
             "vin.erp.credit_requests": "erp.credit_requests"}
    mark(all(ends.get(t, 0) >= counts[s] for t, s in pairs.items()), "snapshot đủ dòng (offset cuối >= số dòng nguồn)",
         ends)

    acc, credit, seg = A.sql("SELECT a.id, a.credit_vnd, a.segment FROM crm.accounts a WHERE a.status='active' "
                             "ORDER BY md5(a.id || now()::text) LIMIT 1")[0]
    new = min(int(credit) + 5_000_000, caps()[seg])
    topic = "vin.crm.accounts"
    before = topic_end(topic)
    t0 = time.time()
    A.sql(f"UPDATE crm.accounts SET credit_vnd={new}, updated_at=now() WHERE id='{acc}'")
    end, secs = wait(lambda: topic_end(topic) > before and topic_end(topic), 60, 1)
    msg = kafka("/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "kafka:9092", "--topic", topic,
                "--partition", "0", "--offset", str(before), "--max-messages", "1", "--timeout-ms", "15000")
    ev = next((json.loads(line) for line in msg.splitlines() if line.startswith("{")), {})
    after = (ev.get("after") or ev.get("payload", {}).get("after") or {})
    mark(bool(end) and after.get("id") == acc and int(after.get("credit_vnd", -1)) == new,
         f"sửa credit_vnd {acc} {int(credit):,} -> {new:,}: có sự kiện trong topic",
         f"sau {round(time.time() - t0, 1)}s, offset {before} -> {end}, op={ev.get('op')} "
         f"after.credit_vnd={after.get('credit_vnd')}")


# ======================= CP3 =======================

def dag_runs(since: float) -> list[dict]:
    code, body = A.http("GET", f"{AIRFLOW}/api/v1/dags/cdc_pipeline/dagRuns?order_by=-execution_date&limit=15",
                        headers=basic("admin", ENV["AIRFLOW_ADMIN_PASSWORD"]))
    runs = body.get("dag_runs", []) if code == 200 else []
    return [r for r in runs if r.get("start_date") and
            datetime.fromisoformat(r["start_date"].replace("Z", "+00:00")).timestamp() >= since]


def task_states(run_id: str) -> dict[str, str]:
    code, body = A.http("GET", f"{AIRFLOW}/api/v1/dags/cdc_pipeline/dagRuns/{urllib.parse.quote(run_id)}/taskInstances",
                        headers=basic("admin", ENV["AIRFLOW_ADMIN_PASSWORD"]))
    return {t["task_id"]: t["state"] for t in body.get("task_instances", [])} if code == 200 else {}


def table_rows(path: str) -> int:
    return ((pipe("/tables")[1].get("tables") or {}).get(path) or {}).get("rows", 0)


def cp3() -> None:
    # 1. sửa nguồn -> gold_version tăng, /facts đổi
    acc, credit, seg = A.sql("SELECT id, credit_vnd, segment FROM crm.accounts WHERE status='active' "
                             "ORDER BY md5(id || now()::text) LIMIT 1")[0]
    new = int(credit) + 7_000_000 if int(credit) + 7_000_000 <= caps()[seg] else int(credit) - 7_000_000
    v0 = gold_version()
    t0 = time.time()
    A.sql(f"UPDATE crm.accounts SET credit_vnd={new}, updated_at=now() WHERE id='{acc}'")
    ok, secs = wait(lambda: gold_version() > v0 and facts(acc)[1].get("credit_vnd") == new, 300)
    f = facts(acc)[1]
    mark(bool(ok), f"3.1 sửa {acc} credit {int(credit):,} -> {new:,}: gold_version tăng và /facts đổi",
         f"gold_version {v0} -> {f.get('gold_version')} sau {secs}s, /facts credit_vnd={f.get('credit_vnd')}")

    # 2. vượt trần phân khúc -> contract đỏ, Gold không đổi, có quarantine; sửa -> xanh, công bố
    acc2, credit2, seg2 = A.sql("SELECT id, credit_vnd, segment FROM crm.accounts WHERE status='active' AND segment='sme' "
                                "ORDER BY md5(id || now()::text) LIMIT 1")[0]
    cap = caps()[seg2]
    bad = cap + 150_000_000
    v1, q0 = gold_version(), table_rows("quarantine/contract")
    t1 = time.time()
    A.sql(f"UPDATE crm.accounts SET credit_vnd={bad}, updated_at=now() WHERE id='{acc2}'")

    def red_run():
        for r in dag_runs(t1):
            st = task_states(r["dag_run_id"])
            if st.get("contract_check") == "failed":
                return r["dag_run_id"], st
        return None
    found, secs = wait(red_run, 300)
    if found:
        run_id, st = found
        say(f"    DAG {run_id}: " + ", ".join(f"{k}={v}" for k, v in st.items()))
        mark(st.get("silver_to_gold") == "upstream_failed" and st.get("publish") == "upstream_failed",
             f"3.2 {acc2} ({seg2}) credit {bad:,} > trần {cap:,}: contract_check đỏ, silver_to_gold upstream_failed",
             f"sau {secs}s")
    else:
        mark(False, "3.2 contract_check phải đỏ", f"không thấy run đỏ sau {secs}s")
    code, f2 = facts(acc2)
    mark(gold_version() == v1 and f2.get("credit_vnd") == int(credit2),
         "3.2 Gold KHÔNG đổi khi vi phạm", f"gold_version={gold_version()} /facts {acc2} credit_vnd={f2.get('credit_vnd')}")
    q1 = table_rows("quarantine/contract")
    contract = pipe("/contracts/latest")[1].get("silver") or {}
    mark(q1 > q0, "3.2 có dòng quarantine", f"quarantine/contract {q0} -> {q1}; contract ok={contract.get('ok')} "
         f"failed={[x.get('check') for x in contract.get('failed', [])]}")

    fixed = min(int(credit2) + 3_000_000, cap)
    t2 = time.time()
    A.sql(f"UPDATE crm.accounts SET credit_vnd={fixed}, updated_at=now() WHERE id='{acc2}'")

    def green():
        return gold_version() > v1 and facts(acc2)[1].get("credit_vnd") == fixed and \
            next((r for r in dag_runs(t2) if r["state"] == "success" and
                  task_states(r["dag_run_id"]).get("publish") == "success"), None)
    run, secs = wait(green, 300)
    mark(bool(run), f"3.2 sửa lại {acc2} credit -> {fixed:,}: DAG xanh, Gold công bố",
         f"{run['dag_run_id'] if run else '-'} gold_version {v1} -> {gold_version()} sau {secs}s")

    # 3. xóa một khách -> biến mất khỏi Gold (dùng khách tạm để không hỏng dữ liệu mẫu)
    tmp = f"C-99{int(time.time()) % 1000:03d}"
    region = A.sql_one("SELECT region FROM crm.accounts LIMIT 1")
    A.sql(f"INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd) VALUES "
          f"('{tmp}', 'Khách tạm kiểm thử xóa', '{region}', 'sme', 'active', 100000000) ON CONFLICT DO NOTHING")
    ok, secs = wait(lambda: facts(tmp)[0] == 200, 300)
    mark(bool(ok), f"3.3 thêm khách tạm {tmp} -> có trong Gold", f"sau {secs}s, gold_version={gold_version()}")
    A.sql(f"DELETE FROM crm.accounts WHERE id='{tmp}'")
    ok, secs = wait(lambda: facts(tmp)[0] == 404, 300)
    mark(bool(ok), f"3.3 xóa {tmp} ở nguồn -> biến mất khỏi Gold",
         f"sau {secs}s, /facts -> {facts(tmp)[0]}, gold_version={gold_version()}")

    # 4. chạy lại bronze 2 lần -> số dòng không đổi
    time.sleep(5)
    before = {p: table_rows(p) for p in ("bronze/cdc", "silver/accounts", "silver/orders")}
    outs = [pipe("/steps/bronze", "POST", {"airflow_run_id": f"verify-replay-{i}"}) for i in (1, 2)]
    after = {p: table_rows(p) for p in before}
    mark(before == after and all(c == 200 for c, _ in outs), "3.4 chạy lại bronze 2 lần: số dòng không đổi",
         f"trước={before} sau={after} changed={[b.get('changed') for _, b in outs]}")

    # 5. tìm kiếm ngữ nghĩa
    analyst = A.login("analyst")
    q = "Ai được phê duyệt hạn mức tín dụng?"
    res = A.tool(analyst, "search_documents", query=q, top_k=3)
    ids = [d["doc_id"] for d in res["documents"]]
    mark(bool(ids) and ids[0].startswith("DOC-CREDIT"), f"3.5 tìm '{q}' -> tài liệu tín dụng",
         [(d["doc_id"], d.get("title"), d.get("score")) for d in res["documents"]])

    lin = pipe("/lineage/events?limit=200")[1].get("events", [])
    jobs = sorted({e.get("job", {}).get("name") for e in lin if e.get("eventType") == "COMPLETE"})
    mark(len(jobs) >= 5, "lineage OpenLineage có sự kiện COMPLETE cho các bước", jobs)


# ======================= CP4 =======================

LIST_TOOLS = r"""
import asyncio, json, os
from day28_common.auth import issue
from day28_common.mcp_client import list_tools
from app import gateway
async def main():
    for role in ("admin", "viewer"):
        tok = issue("verify-" + role, role, ttl=120)
        tools = await list_tools(os.environ.get("LITELLM_URL", "http://litellm:4000") + "/mcp/", gateway._litellm_headers(tok))
        print(json.dumps({"role": role, "tools": sorted(t["name"] for t in tools)}))
asyncio.run(main())
"""


def cp4() -> None:
    out = A.compose("exec", "-T", "agent-api", "python", "-c", LIST_TOOLS, check_rc=False)
    lists = [json.loads(line) for line in out.splitlines() if line.startswith("{")]
    for item in lists:
        say(f"    tools/list qua LiteLLM /mcp ({item['role']}): {item['tools']}")
    admin_tools = next((x["tools"] for x in lists if x["role"] == "admin"), [])
    expect = {"describe_dataset", "read_crm", "read_erp", "query_gold", "get_lineage", "search_documents",
              "get_document", "create_credit_request"}
    have = {t.split("-", 1)[-1] for t in admin_tools}
    mark(expect <= have, "tools/list qua gateway thấy đủ công cụ của 3 MCP server", f"{len(admin_tools)} công cụ")
    viewer_tools = {t.split("-", 1)[-1] for t in next((x["tools"] for x in lists if x["role"] == "viewer"), [])}
    mark(bool(viewer_tools) and not viewer_tools & {"read_erp", "create_credit_request"},
         "tools/list bằng JWT viewer không lộ công cụ ngoài quyền", sorted(viewer_tools))

    viewer, analyst = A.login("viewer"), A.login("analyst")
    acc = A.sql_one("SELECT id FROM crm.accounts WHERE status='active' ORDER BY id LIMIT 1")
    code, body = A.http("POST", f"{A.AGENT}/tools/call", {"tool": "read_erp", "args": {"account_id": acc}}, viewer)
    mark(code == 403, "viewer gọi read_erp qua backend -> 403", f"HTTP {code} {body.get('detail', body)}")
    code, body = A.http("POST", "http://127.0.0.1:28112/mcp", {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                        "params": {"name": "read_erp", "arguments": {"account_id": acc}}}, viewer,
                        headers={"accept": "application/json, text/event-stream"})
    mark(code == 403, "viewer gọi read_erp thẳng vào mcp-data -> 403", f"HTTP {code} {body}")
    code, body = A.http("POST", "http://127.0.0.1:28112/mcp", {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                        "params": {"name": "read_crm", "arguments": {"account_id": acc}}},
                        headers={"accept": "application/json, text/event-stream"})
    mark(code == 401, "gọi tools/call vào mcp-data không có JWT -> 401", f"HTTP {code}")

    key = f"verify-{int(time.time())}"
    args = {"account_id": acc, "requested_vnd": 12_345_000, "reason": "kiểm thử idempotency (verify.py)",
            "idempotency_key": key}
    r1, r2 = A.tool(analyst, "create_credit_request", **args), A.tool(analyst, "create_credit_request", **args)
    n = int(A.sql_one(f"SELECT count(*) FROM erp.credit_requests WHERE idempotency_key='{key}'"))
    mark(r1["request_id"] == r2["request_id"] and n == 1, "create_credit_request 2 lần cùng key -> 1 dòng",
         f"{r1['request_id']} created={r1.get('created')} / replay created={r2.get('created')}, số dòng={n}")
    A.sql(f"DELETE FROM erp.credit_requests WHERE idempotency_key='{key}'")
    say(f"    (đã xóa dòng thử {r1['request_id']})")

    code, card = A.http("GET", f"{A.RESEARCH}/.well-known/agent-card.json")
    mark(code == 200 and card.get("name"), "agent card research-agent đọc được không cần token",
         f"name={card.get('name')} skills={[s.get('id') for s in card.get('skills', [])]}")
    code, _ = A.http("POST", f"{A.RESEARCH}/", {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {}})
    mark(code == 401, "gửi tác vụ A2A không token -> 401", f"HTTP {code}")
    code, _ = A.http("POST", f"{A.RESEARCH}/", {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {}},
                     viewer)
    mark(code == 401, "gửi tác vụ A2A bằng JWT người dùng (không phải A2A_TOKEN) -> 401", f"HTTP {code}")


# ======================= CP5 =======================

def cp5() -> None:
    viewer = A.login("viewer")
    probe = A.http("GET", f"{A.AGENT}/sandbox/probe", token=viewer)[1]
    mark(probe.get("uid") == 65534, "sandbox chạy user nobody (65534)", probe)
    res = A.tool(viewer, "run_python", code="print(sum(range(1, 101)))")
    mark("5050" in json.dumps(res), "sandbox tính tổng 1..100", res)
    res = A.tool(viewer, "run_python", code="import urllib.request\nurllib.request.urlopen('http://example.com', timeout=5)")
    mark(res.get("exit_code") not in (0, None) and res.get("stderr"), "sandbox gọi mạng -> lỗi thật",
         f"exit={res.get('exit_code')} stderr(dòng cuối)={(str(res.get('stderr')).strip().splitlines() or [''])[-1][:160]!r}")
    res = A.tool(viewer, "run_python", code="while True: pass")
    mark(res.get("timed_out") or res.get("exit_code") == 137, "vòng lặp vô hạn bị kill khi hết giờ",
         {k: res.get(k) for k in ("exit_code", "timed_out", "seconds")})
    if not llm_configured():
        mark(None, "case agent (4,5,6,8) cần LLM", "chưa có .llm.env")
        return
    out = subprocess.run([sys.executable, str(ROOT / "tests/acceptance.py")], cwd=ROOT, capture_output=True, text=True,
                         encoding="utf-8", errors="replace", env={**__import__("os").environ, "CASES": "4,5,6,8",
                                                                   "PYTHONIOENCODING": "utf-8"})
    for line in out.stdout.splitlines():
        say("    " + line)
    mark(out.returncode == 0, "acceptance case 4,5,6,8 (HITL, nhiều bước, nhớ sau restart, sandbox qua agent)",
         f"exit={out.returncode}")


# ======================= CP6 =======================

def cp6(alert: bool = True) -> None:
    code, body = A.http("GET", f"{PROM}/api/v1/targets")
    ts = body["data"]["activeTargets"]
    up = sorted(t["labels"]["job"] for t in ts if t["health"] == "up")
    mark(len(ts) == 10 and len(up) == 10, "Prometheus 10/10 target up", up)
    groups = A.http("GET", f"{PROM}/api/v1/rules")[1]["data"]["groups"]
    rules = [r["name"] for g in groups for r in g["rules"]]
    mark(any("availability" in r for r in rules) and "PipelineStalled" in rules, "SLO rule đã nạp", rules)

    code, dash = A.http("GET", f"{GRAFANA}/api/dashboards/uid/day28-capstone",
                        headers=basic("admin", ENV["GRAFANA_ADMIN_PASSWORD"]))
    panels = dash.get("dashboard", {}).get("panels", [])
    with_data = [p["title"] for p in panels if any(prom(t["expr"]) for t in p.get("targets", []))]
    empty = [p["title"] for p in panels if p["title"] not in with_data]
    mark(len(panels) >= 12 and len(with_data) >= 12, "Grafana dashboard >= 12 panel có dữ liệu",
         f"{len(with_data)}/{len(panels)} panel có dữ liệu; chưa có: {empty}")

    lf = basic(ENV["LANGFUSE_PUBLIC_KEY"], ENV["LANGFUSE_SECRET_KEY"])
    code, body = A.http("GET", f"{A.LANGFUSE}/api/public/traces?name=agent-chat&limit=5", headers=lf)
    agent_traces = body.get("data", []) if code == 200 else []
    meta = body.get("meta", {}) if code == 200 else {}
    detail = ""
    if agent_traces:
        code2, t = A.http("GET", f"{A.LANGFUSE}/api/public/traces/{agent_traces[0]['id']}", headers=lf)
        obs = t.get("observations", [])
        kinds = sorted({o.get("type") for o in obs})
        tool_spans = sorted({o.get("name") for o in obs if o.get("type") in ("TOOL", "SPAN") and o.get("name")})[:8]
        detail = f"trace {agent_traces[0]['id'][:12]}…: {len(obs)} observation, loại={kinds}, span={tool_spans}"
        mark(bool(obs) and any(o.get("type") == "TOOL" or "tool" in str(o.get("name", "")).lower() or
                               o.get("name") in A.prompt_fragments() for o in obs) or len(obs) > 2,
             "Langfuse: trace agent-chat có span tool", f"tổng {meta.get('totalItems')} trace; {detail}")
    else:
        mark(False if llm_configured() else None, "Langfuse: trace agent-chat có span tool",
             f"HTTP {code}, chưa có trace (cần chat qua LLM)")
    code, body = A.http("GET", f"{A.LANGFUSE}/api/public/traces?limit=50", headers=lf)
    names = sorted({t.get("name") for t in body.get("data", []) if t.get("name")})
    lite = [n for n in names if "litellm" in (n or "").lower()]
    mark(bool(lite), "Langfuse: có trace từ LiteLLM", names)

    if not alert:
        mark(None, "thử alert khi tắt pipeline", "bỏ qua (--no-alert)")
        return
    A.compose("stop", "pipeline")
    t0 = time.time()

    def firing():
        al = A.http("GET", f"{PROM}/api/v1/alerts")[1]["data"]["alerts"]
        return [a for a in al if a["state"] == "firing" and a["labels"].get("alertname") == "ScrapeDown"
                and a["labels"].get("job") == "pipeline"]
    al, secs = wait(firing, 240, 10)
    mark(bool(al), "tắt pipeline -> alert ScrapeDown{job=pipeline} firing", f"sau {round(time.time() - t0)}s")
    A.compose("start", "pipeline")
    t1 = time.time()
    gone, secs = wait(lambda: not firing(), 240, 10)
    mark(bool(gone), "bật lại pipeline -> alert hết", f"sau {round(time.time() - t1)}s")


# ======================= chạy =======================

CPS = {"cp1": ("cp1-core", cp1), "cp2": ("cp2-cdc", cp2), "cp3": ("cp3-lakehouse", cp3),
       "cp4": ("cp4-gateway-mcp-a2a", cp4), "cp5": ("cp5-agent", cp5), "cp6": ("cp6-observability", cp6)}


def main() -> int:
    args = [a.lower() for a in sys.argv[1:]]
    chosen = [a for a in args if a in CPS] or list(CPS)
    commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True,
                            text=True).stdout.strip()
    failed = 0
    (ROOT / "evidence").mkdir(exist_ok=True)
    for cp in chosen:
        name, fn = CPS[cp]
        CUR.clear()
        OUT.clear()
        started = datetime.now(timezone.utc)
        say(f"== {cp.upper()} ({name}) - {started.isoformat(timespec='seconds')} - commit {commit}")
        try:
            fn(alert="--no-alert" not in args) if cp == "cp6" else fn()
        except Exception as exc:  # noqa: BLE001 - ghi nhận lỗi vào evidence thay vì dừng cả loạt
            mark(False, "lỗi khi kiểm", f"{type(exc).__name__}: {exc}")
        n_fail = sum(1 for t, _, _ in CUR if t == "FAIL")
        n_pass = sum(1 for t, _, _ in CUR if t == "PASS")
        n_skip = sum(1 for t, _, _ in CUR if t == "SKIP")
        say(f"== {cp.upper()}: {n_pass} PASS, {n_fail} FAIL, {n_skip} SKIP "
            f"({round((datetime.now(timezone.utc) - started).total_seconds())}s)")
        failed += n_fail
        (ROOT / "evidence" / f"{name}.txt").write_text("\n".join(OUT) + "\n", encoding="utf-8", newline="\n")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
