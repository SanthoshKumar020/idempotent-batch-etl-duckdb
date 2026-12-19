"""Generate the synthetic daily orders CSVs in data/sample/ (seeded, no PII).

Day 1 (2026-12-17): 100 valid orders + 5 duplicate rows for existing
order_ids (later updated_at) + 4 invalid rows = 109 rows read.
Day 2 (2026-12-18): 25 new orders + 10 updates to day-1 orders
+ 2 invalid rows = 37 rows read.
Some rows are deliberately messy (extra spaces, upper-case status) so the
cleaning rules in sql/02_clean_transform.sql have something to prove.
"""

from __future__ import annotations

import csv
import random
from pathlib import Path

from src.etl import EXPECTED_COLUMNS

CITIES = ["Chennai", "Bengaluru", "Hyderabad"]
PRODUCTS = ["notebook", "water bottle", "backpack", "desk lamp", "keyboard"]
STATUSES = ["placed", "shipped", "delivered"]


def _order(rng: random.Random, n: int, day: str) -> dict[str, str]:
    return {
        "order_id": f"ORD-{n}",
        "customer_id": f"CUST-{rng.randint(1, 60):03d}",
        "order_date": day,
        "city": rng.choice(CITIES),
        "product": rng.choice(PRODUCTS),
        "quantity": str(rng.randint(1, 5)),
        "unit_price": f"{rng.choice([199, 299, 499, 799, 1299])}.00",
        "status": rng.choice(STATUSES),
        "updated_at": f"{day} {rng.randint(8, 20):02d}:{rng.randint(0, 59):02d}:00",
    }


def _write(path: Path, rows: list[dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=EXPECTED_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    print(f"{path}: {len(rows)} rows")


def main() -> None:
    rng = random.Random(42)
    out = Path("data/sample")

    day1 = [_order(rng, 1000 + i, "2026-12-17") for i in range(1, 101)]
    # Messy-but-valid rows the transform must normalise.
    day1[0]["city"] = " chennai "
    day1[1]["status"] = " SHIPPED "
    # Duplicates inside the same file: same order_id, later updated_at.
    duplicates = []
    for row in day1[:5]:
        dup = dict(row)
        dup["status"] = "delivered"
        dup["updated_at"] = "2026-12-17 23:30:00"
        duplicates.append(dup)
    invalid = [
        {**_order(rng, 9001, "2026-12-17"), "quantity": "0"},
        {**_order(rng, 9002, "2026-12-17"), "unit_price": "-50.00"},
        {**_order(rng, 9003, "2026-12-17"), "status": "lost"},
        {**_order(rng, 9004, "2026-12-17"), "order_date": "not-a-date"},
    ]
    _write(out / "orders_2026-12-17.csv", day1 + duplicates + invalid)

    day2_new = [_order(rng, 1100 + i, "2026-12-18") for i in range(1, 26)]
    day2_updates = []
    for row in day1[10:20]:
        upd = dict(row)
        upd["status"] = "delivered"
        upd["updated_at"] = "2026-12-18 09:00:00"
        day2_updates.append(upd)
    day2_invalid = [
        {**_order(rng, 9005, "2026-12-18"), "customer_id": ""},
        {**_order(rng, 9006, "2026-12-18"), "quantity": "two"},
    ]
    _write(
        out / "orders_2026-12-18.csv", day2_new + day2_updates + day2_invalid
    )


if __name__ == "__main__":
    main()
