"""Bộ sinh dữ liệu mẫu CÓ TÍNH XÁC ĐỊNH: cùng seed -> cùng bytes (cùng checksum).

Không dùng thời gian hiện tại, không dùng hash() của Python (bị ngẫu nhiên hóa theo tiến trình):
chỉ random.Random(seed) và một mốc thời gian cố định.

    python -m app.generator --seed 28            # in checksum
    python -m app.generator --seed 28 --out /tmp/x   # ghi CSV
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

BASE_TIME = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
MILLION = 1_000_000

N_ACCOUNTS = 200
N_ORDERS = 2000
N_REQUESTS = 300

REGIONS = ["Hà Nội", "TP. Hồ Chí Minh", "Đà Nẵng", "Hải Phòng", "Cần Thơ", "Bình Dương", "Đồng Nai", "Khánh Hòa"]
# Trần hạn mức theo phân khúc (VND) - phải khớp tài liệu DOC-CREDIT-02 và contract
SEGMENT_CAP = {"sme": 400 * MILLION, "mid": 2_000 * MILLION, "enterprise": 10_000 * MILLION}

_PREFIX = ["Công ty TNHH", "Công ty Cổ phần", "Công ty TNHH MTV", "Doanh nghiệp tư nhân"]
_CORE = [
    "Minh Phát", "Hoàng Long", "An Khang", "Thành Đạt", "Phú Gia", "Việt Tiến", "Sao Mai", "Đại Dương",
    "Tân Phong", "Hưng Thịnh", "Bảo Châu", "Kim Ngân", "Trường Sơn", "Hồng Hà", "Nam Việt", "Phương Đông",
    "Thiên Ân", "Vạn Xuân", "Hải Âu", "Lạc Hồng", "Gia Bảo", "Quang Minh", "Đông Á", "Tràng An",
    "Bình Minh", "Ngọc Lan", "Trí Việt", "Hòa Bình", "Sơn Hà", "Cửu Long",
]
_SUFFIX = [
    "Thiết bị Văn phòng", "Thương mại và Dịch vụ", "Văn phòng phẩm", "Giải pháp In ấn", "Nội thất Văn phòng",
    "Công nghệ", "Xuất nhập khẩu", "Phân phối", "Đầu tư", "Logistics",
]
_REASONS = [
    "Mở rộng chi nhánh mới", "Nhập hàng mùa cao điểm cuối năm", "Trúng thầu dự án trang bị văn phòng",
    "Doanh thu tăng ổn định 6 tháng", "Bổ sung vốn lưu động", "Ký hợp đồng khung với khách lớn",
    "Tăng tần suất đặt hàng", "Thanh toán đúng hạn liên tục",
]


def _pick(rng: random.Random, weights: dict[str, int]) -> str:
    items = list(weights.items())
    total = sum(w for _, w in items)
    x = rng.randrange(total)
    for k, w in items:
        if x < w:
            return k
        x -= w
    return items[-1][0]


def _ts(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S+00")


def generate(seed: int) -> dict[str, list[dict]]:
    rng = random.Random(seed)

    names: set[str] = set()
    accounts = []
    for i in range(N_ACCOUNTS):
        while True:
            name = f"{rng.choice(_PREFIX)} {rng.choice(_SUFFIX)} {rng.choice(_CORE)}"
            if name not in names:
                names.add(name)
                break
        segment = _pick(rng, {"sme": 55, "mid": 30, "enterprise": 15})
        cap = SEGMENT_CAP[segment]
        if segment == "sme":
            credit = rng.randrange(50, 401, 10) * MILLION
        elif segment == "mid":
            credit = rng.randrange(300, 2001, 50) * MILLION
        else:
            credit = rng.randrange(1000, 10001, 100) * MILLION
        credit = min(credit, cap)
        accounts.append({
            "id": f"C-{1001 + i}",
            "display_name": name,
            "region": rng.choice(REGIONS),
            "segment": segment,
            "status": _pick(rng, {"active": 80, "paused": 10, "pending": 10}),
            "credit_vnd": credit,
            "updated_at": _ts(BASE_TIME - timedelta(days=rng.randrange(1, 400), minutes=rng.randrange(1440))),
        })

    orders = []
    for i in range(N_ORDERS):
        acc = rng.choice(accounts)
        seg = acc["segment"]
        if seg == "sme":
            amount = rng.randrange(2, 81) * MILLION
        elif seg == "mid":
            amount = rng.randrange(10, 301) * MILLION
        else:
            amount = rng.randrange(50, 1501) * MILLION
        orders.append({
            "id": f"O-{100001 + i}",
            "account_id": acc["id"],
            "amount_vnd": amount,
            "status": _pick(rng, {"draft": 15, "confirmed": 35, "paid": 50}),
            "updated_at": _ts(BASE_TIME - timedelta(days=rng.randrange(0, 365), minutes=rng.randrange(1440))),
        })

    requests = []
    for i in range(N_REQUESTS):
        acc = rng.choice(accounts)
        cap = SEGMENT_CAP[acc["segment"]]
        step = max(MILLION, cap // 400 // MILLION * MILLION)
        requested = rng.randrange(1, 101) * step
        requests.append({
            "id": f"R-{100001 + i}",
            "account_id": acc["id"],
            "requested_vnd": requested,
            "reason": rng.choice(_REASONS),
            "status": _pick(rng, {"submitted": 30, "approved": 45, "rejected": 25}),
            "idempotency_key": f"seed-{seed}-{i + 1:04d}",
            "created_by": "seed",
            "updated_at": _ts(BASE_TIME - timedelta(days=rng.randrange(0, 200), minutes=rng.randrange(1440))),
        })

    return {"accounts": accounts, "orders": orders, "credit_requests": requests}


COLUMNS = {
    "accounts": ["id", "display_name", "region", "segment", "status", "credit_vnd", "updated_at"],
    "orders": ["id", "account_id", "amount_vnd", "status", "updated_at"],
    "credit_requests": ["id", "account_id", "requested_vnd", "reason", "status", "idempotency_key",
                        "created_by", "updated_at"],
}


def to_csv(rows: list[dict], cols: list[str]) -> bytes:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(cols)
    for r in rows:
        w.writerow([r[c] for c in cols])
    return buf.getvalue().encode("utf-8")


def checksum(data: dict[str, list[dict]]) -> str:
    h = hashlib.sha256()
    for name in ("accounts", "orders", "credit_requests"):
        h.update(name.encode())
        h.update(to_csv(data[name], COLUMNS[name]))
    return h.hexdigest()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=28)
    ap.add_argument("--out")
    args = ap.parse_args()
    data = generate(args.seed)
    if args.out:
        out = Path(args.out)
        out.mkdir(parents=True, exist_ok=True)
        for name, rows in data.items():
            (out / f"{name}.csv").write_bytes(to_csv(rows, COLUMNS[name]))
    counts = {k: len(v) for k, v in data.items()}
    print(f"seed={args.seed} counts={counts} sha256={checksum(data)}")


if __name__ == "__main__":
    main()
