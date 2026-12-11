"""orders_checks.py - pure-Python checks for the orders feed (no Airflow, no SFTP).

Keeping these separate makes them easy to unit-test on their own.
"""
import csv
import hashlib
from pathlib import Path

EXPECTED_HEADER = ["order_id", "order_date", "customer_id", "amount"]


class BadFileError(Exception):
    """The file arrived, but its content is wrong. Retrying will not fix it."""


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read_expected_sha(sidecar_text: str) -> str:
    """'<64 hex chars>  orders_2026-12-09.csv' -> '<64 hex chars>'"""
    parts = sidecar_text.split()
    if not parts or len(parts[0]) != 64:
        raise BadFileError(f"checksum file is malformed: {sidecar_text!r}")
    return parts[0].lower()


def validate_orders_csv(path: Path) -> int:
    """Check structure and content. Returns the number of data rows."""
    seen_ids: set[str] = set()
    with path.open(newline="") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if header != EXPECTED_HEADER:
            raise BadFileError(f"unexpected header {header}, expected {EXPECTED_HEADER}")
        rows = 0
        for line_no, row in enumerate(reader, start=2):
            if len(row) != len(EXPECTED_HEADER):
                raise BadFileError(f"line {line_no}: expected 4 columns, got {len(row)}")
            order_id, _order_date, _customer_id, amount = row
            if order_id in seen_ids:
                raise BadFileError(f"line {line_no}: duplicate order_id {order_id}")
            seen_ids.add(order_id)
            try:
                if float(amount) < 0:
                    raise ValueError
            except ValueError:
                raise BadFileError(f"line {line_no}: bad amount {amount!r}") from None
            rows += 1
    if rows == 0:
        raise BadFileError("file has a header but no data rows")
    return rows