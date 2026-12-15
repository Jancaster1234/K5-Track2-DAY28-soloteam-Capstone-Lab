"""Thử tải + chaos có số đo, ghi evidence/load-chaos.txt (chỉ thư viện chuẩn).

    python scripts/loadtest.py [--users 20] [--no-chaos]

1. Tải: N người dùng đồng thời, mỗi người 1 câu tra cứu CRM thật (/chat) -> p50/p95/max, tỷ lệ lỗi, thông lượng.
2. Chaos A: dừng qdrant -> hỏi chính sách (agent phải báo lỗi thật, không bịa) -> bật lại -> đo thời gian phục hồi.
3. Chaos B: dừng kafka -> sửa CRM -> bật lại -> đo thời gian tới khi Gold công bố giá trị mới (CDC bắt kịp).
4. Chaos C: restart litellm giữa lúc tải -> đếm lượt lỗi và thời gian phục hồi.
"""
from __future__ import annotations

import statistics
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
import acceptance as A  # noqa: E402

OUT: list[str] = []
PIPE = "http://127.0.0.1:28116"


def say(msg: str) -> None:
    print(msg, flush=True)
    OUT.append(msg)


def one_chat(token: str, msg: str, results: list, lock: threading.Lock) -> None:
    t0 = time.time()
    code, body = A.http("POST", f"{A.AGENT}/chat", {"message": msg}, token, timeout=180)
    dt = time.time() - t0
    with lock:
        results.append((code, dt, body.get("status") if isinstance(body, dict) else None))


def load(users: int, label: str) -> dict:
    analyst = A.login("analyst")
    accs = [r["id"] for r in A.tool(analyst, "read_crm", limit=200)["rows"]][:users]
    results: list = []
    lock = threading.Lock()
    threads = [threading.Thread(target=one_chat, args=(analyst, f"Hạn mức tín dụng của {a} là bao nhiêu?", results, lock))
               for a in accs]
    t0 = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    wall = time.time() - t0
    lat = sorted(dt for _, dt, _ in results)
    ok = sum(1 for c, _, s in results if c == 200 and s == "done")
    codes = sorted({c for c, _, _ in results})
    p95 = lat[max(0, int(round(0.95 * len(lat))) - 1)]
    stats = {"users": users, "ok": ok, "errors": len(results) - ok, "p50_s": round(statistics.median(lat), 1),
             "p95_s": round(p95, 1), "max_s": round(lat[-1], 1), "wall_s": round(wall, 1),
             "throughput_chat_per_min": round(len(results) / wall * 60, 1), "http_codes": codes}
    say(f"  [{label}] {stats}")
    return stats


def wait(fn, timeout: float, every: float = 3.0):
    t0 = time.time()
    while time.time() - t0 < timeout:
        v = fn()
        if v:
            return v, round(time.time() - t0, 1)
        time.sleep(every)
    return None, round(time.time() - t0, 1)


def chaos_qdrant() -> None:
    analyst = A.login("analyst")
    q = "Điều kiện để được nâng hạn mức tín dụng là gì?"
    A.compose("stop", "qdrant")
    try:
        code, body = A.http("POST", f"{A.AGENT}/chat", {"message": q}, analyst, timeout=180)
        ans = A.norm(body.get("answer", ""))
        honest = any(w in ans for w in ("lỗi", "không thể", "không truy cập", "thử lại", "gián đoạn", "không lấy được"))
        say(f"  [qdrant dừng] HTTP {code} status={body.get('status')} báo lỗi thật={honest} "
            f"trích DOC-CREDIT={'DOC-CREDIT' in body.get('answer', '')} :: {body.get('answer', '')[:150]!r}")
    finally:
        t0 = time.time()
        A.compose("start", "qdrant")

    def search_ok():
        c, b = A.http("POST", f"{A.AGENT}/tools/call", {"tool": "search_documents", "args": {"query": q, "top_k": 1}},
                      analyst, timeout=30)
        return c == 200 and b.get("result", {}).get("count", 0) > 0
    ok, secs = wait(search_ok, 180)
    say(f"  [qdrant bật lại] search_documents phục hồi={bool(ok)} sau {round(time.time() - t0, 1)}s")


def chaos_kafka() -> None:
    acc, credit, seg = A.sql("SELECT id, credit_vnd, segment FROM crm.accounts WHERE status='active' AND segment='mid' "
                             "ORDER BY md5(id || now()::text) LIMIT 1")[0]
    cap = A._caps()[seg]
    new = int(credit) + 4_000_000 if int(credit) + 4_000_000 <= cap else int(credit) - 4_000_000
    A.compose("stop", "kafka")
    A.sql(f"UPDATE crm.accounts SET credit_vnd={new}, updated_at=now() WHERE id='{acc}'")
    say(f"  [kafka dừng] sửa {acc} credit {int(credit):,} -> {new:,} khi Kafka đang tắt; chờ 60s")
    time.sleep(60)
    code, f = A.http("GET", f"{PIPE}/facts/{acc}", token=A.ENV["PIPELINE_TOKEN"])
    say(f"  [kafka dừng] Gold vẫn phục vụ: HTTP {code} credit_vnd={f.get('credit_vnd')} v{f.get('gold_version')}")
    t0 = time.time()
    A.compose("start", "kafka")

    def caught_up():
        c, b = A.http("GET", f"{PIPE}/facts/{acc}", token=A.ENV["PIPELINE_TOKEN"])
        return b if c == 200 and b.get("credit_vnd") == new else None
    b, _ = wait(caught_up, 600, 5)
    say(f"  [kafka bật lại] CDC bắt kịp, Gold có giá trị mới={bool(b)} sau {round(time.time() - t0, 1)}s "
        f"(gold_version={b.get('gold_version') if b else '-'}); connector="
        f"{A.http('GET', 'http://127.0.0.1:28115/connectors/vin-cdc/status')[1].get('connector', {}).get('state')}")


def chaos_litellm(users: int) -> None:
    res: dict = {}

    def run():
        res["s"] = load(users, f"tải {users} người khi restart litellm")
    th = threading.Thread(target=run)
    th.start()
    time.sleep(3)
    t0 = time.time()
    A.compose("restart", "litellm")
    ok, _ = wait(lambda: A.http("GET", "http://127.0.0.1:28108/health/liveliness")[0] == 200, 180, 2)
    say(f"  [litellm restart] gateway sống lại sau {round(time.time() - t0, 1)}s")
    th.join()
    time.sleep(5)
    load(users, f"tải {users} người sau khi litellm phục hồi")


def main() -> int:
    users = int(sys.argv[sys.argv.index("--users") + 1]) if "--users" in sys.argv else 20
    say(f"== load/chaos {datetime.now(timezone.utc).isoformat(timespec='seconds')} ==")
    say("1. Tải")
    load(1, "khởi động 1 người")
    load(users // 2, f"{users // 2} người đồng thời")
    load(users, f"{users} người đồng thời")
    if "--no-chaos" not in sys.argv:
        say("2. Chaos A: Qdrant tắt")
        chaos_qdrant()
        say("3. Chaos B: Kafka tắt khi nguồn thay đổi")
        chaos_kafka()
        say("4. Chaos C: LiteLLM restart giữa lúc tải")
        chaos_litellm(users // 2)
    (ROOT / "evidence" / "load-chaos.txt").write_text("\n".join(OUT) + "\n", encoding="utf-8", newline="\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
