"""Logging có lọc bí mật: mọi giá trị trong biến môi trường nhạy cảm bị thay bằng ***."""
from __future__ import annotations

import logging
import os
import re

_SENSITIVE = re.compile(r"(PASSWORD|SECRET|TOKEN|_KEY|MASTER)", re.I)


def _secrets() -> list[str]:
    vals = []
    for k, v in os.environ.items():
        if _SENSITIVE.search(k) and v and len(v) >= 8:
            vals.append(v)
    return sorted(set(vals), key=len, reverse=True)


class RedactFilter(logging.Filter):
    def __init__(self) -> None:
        super().__init__()
        self._vals = _secrets()
        self._jwt = re.compile(r"eyJ[\w-]+\.[\w-]+\.[\w-]+")

    def filter(self, record: logging.LogRecord) -> bool:
        msg = record.getMessage()
        red = msg
        for v in self._vals:
            if v in red:
                red = red.replace(v, "***")
        red = self._jwt.sub("eyJ***", red)
        if red != msg:
            record.msg, record.args = red, ()
        return True


def setup(name: str) -> logging.Logger:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    flt = RedactFilter()
    for h in logging.getLogger().handlers:
        h.addFilter(flt)
    for noisy in ("httpx", "httpcore", "uvicorn.access", "mcp", "kafka"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    return logging.getLogger(name)
