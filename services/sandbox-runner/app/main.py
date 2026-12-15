"""sandbox-runner: chạy Python không tin cậy trong container tạm, cứng hóa.

Người gọi chỉ gửi `code`; image, mount, mạng, user, giới hạn đều cố định ở đây.
Runtime: gVisor `runsc` nếu Docker host có, nếu không `runc` + đủ cờ cứng hóa.
"""
from __future__ import annotations

import os
import threading
import time
import uuid

import docker
from docker.errors import APIError, ImageNotFound, NotFound
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, Field

from day28_common.auth import bearer, same_secret
from day28_common.logs import setup

log = setup("sandbox-runner")
app = FastAPI(title="day28 sandbox-runner")

IMAGE = os.environ.get("SANDBOX_IMAGE", "python:3.12-slim")
TIMEOUT = float(os.environ.get("SANDBOX_TIMEOUT", "10"))
MEM = os.environ.get("SANDBOX_MEM", "128m")
TOKEN = os.environ.get("SANDBOX_TOKEN", "")
PREFERRED_RUNTIME = os.environ.get("SANDBOX_RUNTIME", "auto")  # auto | runsc | runc

RUNS = Counter("day28_sandbox_runs_total", "Số lần chạy sandbox", ["outcome"])
RUN_SECONDS = Histogram("day28_sandbox_run_seconds", "Thời gian chạy sandbox")

_client = None
_runtime: str | None = None
_pull_lock = threading.Lock()


def client() -> docker.DockerClient:
    global _client
    if _client is None:
        _client = docker.from_env(timeout=60)
    return _client


def runtime() -> str:
    global _runtime
    if _runtime is None:
        available = set((client().info().get("Runtimes") or {}).keys())
        if PREFERRED_RUNTIME == "auto":
            _runtime = "runsc" if "runsc" in available else "runc"
        else:
            _runtime = PREFERRED_RUNTIME
        log.info("sandbox runtime=%s (có sẵn: %s)", _runtime, sorted(available))
    return _runtime


def ensure_image() -> None:
    with _pull_lock:
        try:
            client().images.get(IMAGE)
        except ImageNotFound:
            log.info("kéo image sandbox %s", IMAGE)
            client().images.pull(IMAGE)


def _auth(request: Request) -> None:
    if not same_secret(bearer(request.headers.get("authorization")), TOKEN):
        raise HTTPException(401, "cần bearer SANDBOX_TOKEN")


class RunBody(BaseModel):
    code: str = Field(min_length=1, max_length=8000)


def execute(code: str) -> dict:
    ensure_image()
    rt = runtime()
    name = f"day28-sbx-{uuid.uuid4().hex[:12]}"
    t0 = time.time()
    container = None
    timed_out = False
    try:
        container = client().containers.create(
            IMAGE,
            command=["python", "-I", "-S", "-c", code],
            name=name,
            labels={"day28.sandbox": "1"},
            network_mode="none",          # không mạng
            read_only=True,               # FS gốc chỉ đọc
            cap_drop=["ALL"],
            security_opt=["no-new-privileges:true"],
            user="65534:65534",           # nobody
            pids_limit=64,
            mem_limit=MEM,
            memswap_limit=MEM,            # không swap
            nano_cpus=500_000_000,        # 0.5 CPU
            tmpfs={"/tmp": "rw,noexec,nosuid,nodev,size=16m"},
            working_dir="/tmp",
            environment={"HOME": "/tmp", "PYTHONDONTWRITEBYTECODE": "1"},
            runtime=rt,
            ipc_mode="none",
            stdin_open=False,
            detach=True,
        )
        container.start()
        try:
            result = container.wait(timeout=TIMEOUT)
            exit_code = int(result.get("StatusCode", -1))
        except Exception:  # noqa: BLE001 - hết thời gian
            timed_out = True
            try:
                container.kill()
            except APIError:
                pass
            exit_code = 137
        stdout = container.logs(stdout=True, stderr=False).decode("utf-8", "replace")[:4000]
        stderr = container.logs(stdout=False, stderr=True).decode("utf-8", "replace")[:2000]
        container.reload()
        state = container.attrs.get("State", {})
        host_cfg = container.attrs.get("HostConfig", {})
        return {"exit_code": exit_code, "timed_out": timed_out, "stdout": stdout, "stderr": stderr,
                "oom_killed": bool(state.get("OOMKilled")), "runtime": host_cfg.get("Runtime") or rt,
                "seconds": round(time.time() - t0, 3)}
    finally:
        if container is not None:
            try:
                container.remove(force=True)  # luôn xóa
            except (APIError, NotFound):
                pass


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/run")
def run(body: RunBody, request: Request) -> dict:
    _auth(request)
    with RUN_SECONDS.time():
        try:
            res = execute(body.code)
        except Exception as exc:  # noqa: BLE001
            RUNS.labels("error").inc()
            log.exception("sandbox lỗi hạ tầng")
            raise HTTPException(500, f"sandbox lỗi: {type(exc).__name__}") from exc
    outcome = "timeout" if res["timed_out"] else ("ok" if res["exit_code"] == 0 else "error")
    RUNS.labels(outcome).inc()
    return res


@app.get("/probe")
def probe(request: Request) -> dict:
    _auth(request)
    res = execute("import platform,os;print(platform.release());print(os.getuid())")
    lines = res["stdout"].split()
    return {"kernel": lines[0] if lines else None, "uid": int(lines[1]) if len(lines) > 1 else None,
            "runtime": res["runtime"], "image": IMAGE, "network": "none", "read_only_rootfs": True,
            "cap_drop": "ALL", "no_new_privileges": True, "user": "65534:65534", "pids_limit": 64,
            "memory": MEM, "timeout_seconds": TIMEOUT}


@app.on_event("startup")
def _warm() -> None:
    threading.Thread(target=lambda: (ensure_image(), runtime()), daemon=True).start()
