"""Demo end-to-end (cần .llm.env): đổi CRM -> Gold tăng version -> hỏi agent -> tạo yêu cầu (duyệt) -> trace.

    python scripts/demo.py [C-1005]
"""
from __future__ import annotations

import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
import acceptance as A  # noqa: E402

PIPE = "http://127.0.0.1:28116"


def pipe(path: str) -> tuple[int, dict]:
    return A.http("GET", f"{PIPE}{path}", token=A.ENV["PIPELINE_TOKEN"])


def step(n: int, title: str) -> None:
    print(f"\n=== {n}. {title}", flush=True)


def main() -> int:
    acc = sys.argv[1] if len(sys.argv) > 1 else A.sql_one(
        "SELECT id FROM crm.accounts WHERE status='active' AND segment='mid' ORDER BY id LIMIT 1")
    credit, seg = A.sql(f"SELECT credit_vnd, segment FROM crm.accounts WHERE id='{acc}'")[0]
    new = int(credit) + 10_000_000

    step(1, f"Sửa CRM: {acc} ({seg}) credit_vnd {int(credit):,} -> {new:,}")
    v0 = pipe("/publication")[1]["gold_version"]
    A.sql(f"UPDATE crm.accounts SET credit_vnd={new}, updated_at=now() WHERE id='{acc}'")
    t0 = time.time()
    while time.time() - t0 < 300:
        f = pipe(f"/facts/{acc}")[1]
        if f.get("gold_version", -1) > v0 and f.get("credit_vnd") == new:
            break
        time.sleep(5)
    print(f"    CDC -> Bronze -> Silver -> contract -> Gold: gold_version {v0} -> {f.get('gold_version')} "
          f"sau {time.time() - t0:.0f}s; /facts/{acc}.credit_vnd = {f.get('credit_vnd'):,}")

    analyst = A.login("analyst")
    thread = f"demo-{uuid.uuid4().hex[:8]}"
    step(2, "Hỏi agent (analyst)")
    r = A.chat(analyst, f"Hạn mức tín dụng hiện tại của {acc} là bao nhiêu và doanh thu đã xác nhận của khách này? "
                        "Nêu gold_version.", thread)
    print(r["answer"])

    step(3, "Đề xuất nâng hạn mức -> chờ duyệt")
    r = A.chat(analyst, f"Tạo yêu cầu nâng hạn mức 50.000.000 VND cho {acc}, lý do: mở rộng đơn hàng quý tới.", thread)
    print(f"    status={r['status']} pending={r.get('interrupt')}")
    if r["status"] == "approval_required":
        step(4, "Người duyệt (analyst) đồng ý")
        code, body = A.resume(analyst, thread, True)
        print(f"    HTTP {code}: {body.get('answer', body)}")
        rid = (__import__("re").search(r"R-\d+", body.get("answer", "")) or [None])[0]
        print("    ERP:", A.sql(f"SELECT id, account_id, requested_vnd, status, created_by FROM erp.credit_requests "
                                 f"WHERE id='{rid}'") if rid else "không thấy mã R- trong câu trả lời")

    step(5, "Trace")
    print(f"    Langfuse: http://127.0.0.1:28109 -> Tracing -> session 'analyst:{thread}' (trace 'agent-chat')")
    print("    Grafana:  http://127.0.0.1:28105/d/day28-capstone")
    return 0


if __name__ == "__main__":
    sys.exit(main())
