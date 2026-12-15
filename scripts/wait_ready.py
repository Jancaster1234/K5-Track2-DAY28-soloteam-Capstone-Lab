"""Chờ hệ thống sẵn sàng (thay cho `docker compose up --wait`, vốn treo với job chạy một lần).

    python scripts/wait_ready.py            # chờ tối đa 20 phút
    python scripts/wait_ready.py --status   # in trạng thái rồi thoát
"""
from __future__ import annotations

import json
import subprocess
import sys
import time

for _s in (sys.stdout, sys.stderr):
    if hasattr(_s, "reconfigure"):
        _s.reconfigure(encoding="utf-8", errors="replace")

ONE_SHOT = {"seed", "register-cdc", "airflow-init", "litellm-init"}
TIMEOUT = 20 * 60


def ps() -> list[dict]:
    out = subprocess.run(["docker", "compose", "ps", "-a", "--format", "json"], capture_output=True, text=True,
                         encoding="utf-8")
    if out.returncode != 0:
        raise SystemExit(out.stderr)
    text = out.stdout.strip()
    if not text:
        return []
    if text.startswith("["):
        return json.loads(text)
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def summarize(rows: list[dict]) -> tuple[list[str], list[str], list[str]]:
    ok, waiting, failed = [], [], []
    for r in rows:
        svc, state, health = r["Service"], r.get("State", ""), r.get("Health", "")
        status = r.get("Status", "")
        if not health and "health: starting" in status:
            health = "starting"
        elif not health and "unhealthy" in status:
            health = "unhealthy"
        elif not health and "healthy" in status:
            health = "healthy"
        if svc in ONE_SHOT:
            if state == "exited":
                (ok if r.get("ExitCode", 1) == 0 else failed).append(svc)
            else:
                waiting.append(svc)
        elif state == "running" and health in ("healthy", ""):
            ok.append(svc)
        elif state in ("exited", "dead") or health == "unhealthy":
            (failed if state != "running" else waiting).append(svc)
        else:
            waiting.append(svc)
    return ok, waiting, failed


def table(rows: list[dict]) -> None:
    for r in sorted(rows, key=lambda r: r["Service"]):
        kind = "one-shot" if r["Service"] in ONE_SHOT else "service"
        print(f"  {r['Service']:<20} {kind:<9} {r.get('State', ''):<9} {r.get('Health', '') or '-':<10} "
              f"{r.get('Status', '')}")


def main() -> None:
    if "--status" in sys.argv:
        rows = ps()
        table(rows)
        ok, waiting, failed = summarize(rows)
        long_running = [r for r in rows if r["Service"] not in ONE_SHOT]
        healthy = [r for r in long_running if r["Service"] in ok]
        print(f"\n{len(healthy)}/{len(long_running)} container chạy lâu đã healthy; one-shot lỗi: "
              f"{[s for s in failed if s in ONE_SHOT] or 'không'}")
        return
    t0 = time.time()
    last = None
    while time.time() - t0 < TIMEOUT:
        rows = ps()
        ok, waiting, failed = summarize(rows)
        hard_fail = [s for s in failed if s in ONE_SHOT]
        if hard_fail:
            table(rows)
            subprocess.run(["docker", "compose", "logs", "--tail=40", *hard_fail])
            raise SystemExit(f"up: job một lần thất bại: {hard_fail}")
        msg = f"up: {len(ok)}/{len(rows)} sẵn sàng; chờ: {', '.join(sorted(waiting)) or '-'}"
        if msg != last:
            print(f"[{int(time.time() - t0):4d}s] {msg}", flush=True)
            last = msg
        if rows and not waiting and not failed:
            table(rows)
            n = len([r for r in rows if r["Service"] not in ONE_SHOT])
            print(f"up: XONG sau {int(time.time() - t0)}s - {n} container chạy lâu healthy, 4 job một lần thoát 0.")
            print("    agent-api http://127.0.0.1:28101  airflow :28102  grafana :28105  langfuse :28109")
            return
        time.sleep(5)
    table(ps())
    raise SystemExit("up: quá thời gian chờ")


if __name__ == "__main__":
    main()
