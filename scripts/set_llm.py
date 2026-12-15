"""Cấu hình khóa mô hình trong một lệnh: chọn nhà cung cấp, dán khóa (ẩn), ghi .llm.env, khởi động lại LiteLLM, thử chat.

    python scripts/set_llm.py
Khóa chỉ được ghi vào .llm.env (gitignore, quyền 600); không in ra màn hình, không ghi log.
"""
from __future__ import annotations

import getpass
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

for _s in (sys.stdout, sys.stderr):
    if hasattr(_s, "reconfigure"):
        _s.reconfigure(encoding="utf-8", errors="replace")

ROOT = Path(__file__).resolve().parents[1]
CHOICES = {
    "1": ("OpenRouter", "openrouter/anthropic/claude-haiku-4.5"),
    "2": ("Anthropic", "anthropic/claude-haiku-4-5"),
    "3": ("OpenAI", "openai/gpt-4o-mini"),
}


def env_value(name: str) -> str:
    for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        if line.startswith(name + "="):
            return line.split("=", 1)[1].strip()
    return ""


def main() -> int:
    print("Chọn nhà cung cấp mô hình:")
    for k, (name, model) in CHOICES.items():
        print(f"  {k}. {name:<10} ({model})")
    print("  4. Khác (tự nhập model theo cú pháp LiteLLM)")
    pick = input("Số [1]: ").strip() or "1"
    if pick in CHOICES:
        model = CHOICES[pick][1]
    else:
        model = input("LLM_MODEL (vd openrouter/google/gemini-2.5-flash): ").strip()
    if not model:
        print("Chưa nhập model.")
        return 1
    key = getpass.getpass("Dán API key (sẽ không hiện ra) rồi Enter: ").strip().strip('"').strip("'")
    if len(key) < 10:
        print("Khóa trống hoặc quá ngắn - chạy lại lệnh.")
        return 1

    path = ROOT / ".llm.env"
    path.write_text(f"LLM_MODEL={model}\nLLM_API_KEY={key}\n", encoding="utf-8", newline="\n")
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass
    print(f"Đã ghi .llm.env (model {model}). Đang khởi động lại LiteLLM...")

    r = subprocess.run(["docker", "compose", "up", "-d", "--force-recreate", "--no-deps", "litellm"], cwd=ROOT,
                       capture_output=True, text=True, encoding="utf-8", errors="replace")
    if r.returncode != 0:
        print("Không khởi động lại được LiteLLM (Docker Desktop đã mở chưa?):\n" + r.stderr[-500:])
        return 1

    t0 = time.time()
    while time.time() - t0 < 180:
        try:
            urllib.request.urlopen("http://127.0.0.1:28108/health/liveliness", timeout=3)
            break
        except OSError:
            time.sleep(3)

    body = json.dumps({"model": "llm", "max_tokens": 20,
                       "messages": [{"role": "user", "content": "Trả lời đúng một từ: xin chào"}]}).encode()
    req = urllib.request.Request("http://127.0.0.1:28108/v1/chat/completions", data=body, method="POST", headers={
        "content-type": "application/json", "Authorization": f"Bearer {env_value('LITELLM_KEY_AGENT')}"})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=90) as resp:
                text = json.loads(resp.read())["choices"][0]["message"]["content"]
            print(f"\nOK - mô hình trả lời: {text!r}\nXong. Báo lại: \"đã có khóa\".")
            return 0
        except urllib.error.HTTPError as e:
            msg = e.read().decode("utf-8", "replace").replace(key, "***")[:400]
            if e.code in (401, 403) or "auth" in msg.lower() or "api key" in msg.lower():
                print(f"\nKhóa bị từ chối (HTTP {e.code}). Kiểm tra lại khóa / nhà cung cấp rồi chạy lại lệnh.\n{msg}")
                return 1
            last = f"HTTP {e.code}: {msg}"
        except OSError as e:
            last = str(e)
        time.sleep(10)
    print(f"\nChưa gọi được mô hình: {last}\n(Có thể do hết tiền/sai tên model.) Chạy lại lệnh sau khi kiểm tra.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
