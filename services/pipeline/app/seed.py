"""Nạp dữ liệu mẫu vào Postgres (chạy một lần, idempotent: bỏ qua nếu đã có dữ liệu)."""
from __future__ import annotations

import os
import sys
import time

import psycopg

from .generator import COLUMNS, checksum, generate


def connect() -> psycopg.Connection:
    dsn = (f"host={os.environ.get('PG_HOST', 'postgres')} dbname=capstone user=postgres "
           f"password={os.environ['PG_ADMIN_PASSWORD']}")
    for _ in range(60):
        try:
            return psycopg.connect(dsn)
        except psycopg.OperationalError:
            time.sleep(2)
    raise SystemExit("seed: không kết nối được Postgres")


def main() -> None:
    seed = int(os.environ.get("DATA_SEED", "28"))
    with connect() as conn:
        n = conn.execute("SELECT count(*) FROM crm.accounts").fetchone()[0]
        if n > 0:
            print(f"seed: crm.accounts đã có {n} dòng, bỏ qua (idempotent)")
            return
        data = generate(seed)
        with conn.transaction():
            for table, schema in (("accounts", "crm"), ("orders", "erp"), ("credit_requests", "erp")):
                cols = COLUMNS[table]
                with conn.cursor().copy(f"COPY {schema}.{table} ({', '.join(cols)}) FROM STDIN") as cp:
                    for row in data[table]:
                        cp.write_row([row[c] for c in cols])
        counts = {k: len(v) for k, v in data.items()}
        print(f"seed: đã nạp seed={seed} {counts} sha256={checksum(data)}")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # noqa: BLE001
        print(f"seed: lỗi {type(exc).__name__}: {exc}", file=sys.stderr)
        raise
