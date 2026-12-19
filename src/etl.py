"""Idempotent batch ETL: daily orders CSV -> staging -> clean DuckDB table.

Personal / portfolio project. Synthetic data only.

Idempotency contract: running the same file any number of times leaves
``clean_orders`` with exactly one row per ``order_id`` and the same values.
The second run reports inserted=0, updated=0, unchanged=<valid rows>.

How it works, per file, inside one transaction:
  1. Land the raw CSV in ``staging_orders`` (all VARCHAR, with source file,
     batch id and original row number).
  2. Build a typed, validated, de-duplicated batch with
     ``sql/02_clean_transform.sql`` (latest ``updated_at`` wins per order).
  3. Compare the batch with ``clean_orders`` to count inserted / updated /
     unchanged, then upsert on the ``order_id`` primary key.
  4. Write one ``etl_run_log`` row with the file hash and all counts.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import duckdb

EXPECTED_COLUMNS = [
    "order_id",
    "customer_id",
    "order_date",
    "city",
    "product",
    "quantity",
    "unit_price",
    "status",
    "updated_at",
]

REPO_ROOT = Path(__file__).resolve().parents[1]


@dataclass
class RunSummary:
    source_file: str
    rows_read: int
    rows_inserted: int
    rows_updated: int
    rows_unchanged: int
    rows_invalid: int
    rows_duplicate: int

    def as_line(self) -> str:
        return (
            f"file={self.source_file} rows_read={self.rows_read} "
            f"inserted={self.rows_inserted} updated={self.rows_updated} "
            f"unchanged={self.rows_unchanged} invalid={self.rows_invalid} "
            f"duplicates_in_file={self.rows_duplicate}"
        )


def _sql(name: str) -> str:
    return (REPO_ROOT / "sql" / name).read_text(encoding="utf-8")


def init_db(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(_sql("01_schema.sql"))


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        if reader.fieldnames != EXPECTED_COLUMNS:
            raise ValueError(
                f"{path.name}: expected columns {EXPECTED_COLUMNS}, "
                f"got {reader.fieldnames}"
            )
        return [dict(row) for row in reader]


def load_file(con: duckdb.DuckDBPyConnection, path: Path) -> RunSummary:
    """Load one daily CSV into clean_orders. Safe to re-run (idempotent)."""
    rows = _read_csv(path)
    file_hash = hashlib.sha256(path.read_bytes()).hexdigest()
    batch_id = uuid.uuid4().hex
    run_id = uuid.uuid4().hex
    started_at = datetime.now(UTC).replace(tzinfo=None)

    con.execute("BEGIN TRANSACTION")
    try:
        # 1. Stage the raw file. Old staging for this file is replaced, so
        #    staging always shows the latest version of each daily file.
        con.execute(
            "DELETE FROM staging_orders WHERE source_file = ?", [path.name]
        )
        con.executemany(
            "INSERT INTO staging_orders VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                [batch_id, path.name, i + 1] + [row[c] for c in EXPECTED_COLUMNS]
                for i, row in enumerate(rows)
            ],
        )

        # 2. Typed / validated / de-duplicated batch (see the SQL file).
        con.execute(_sql("02_clean_transform.sql"), [batch_id])

        valid_rows = con.execute(
            """
            SELECT COUNT(*) FROM staging_orders s
            WHERE s.batch_id = ?
              AND NULLIF(TRIM(s.order_id), '') IS NOT NULL
              AND NULLIF(TRIM(s.customer_id), '') IS NOT NULL
              AND TRY_CAST(TRIM(s.order_date) AS DATE) IS NOT NULL
              AND TRIM(s.city) <> '' AND TRIM(s.product) <> ''
              AND TRY_CAST(TRIM(s.quantity) AS INTEGER) > 0
              AND TRY_CAST(TRIM(s.unit_price) AS DECIMAL(10, 2)) >= 0
              AND LOWER(TRIM(s.status)) IN
                  ('placed', 'shipped', 'delivered', 'cancelled')
              AND TRY_CAST(TRIM(s.updated_at) AS TIMESTAMP) IS NOT NULL
            """,
            [batch_id],
        ).fetchone()[0]
        batch_rows = con.execute("SELECT COUNT(*) FROM clean_batch").fetchone()[0]

        # 3. Count what the upsert will do, before doing it. A row counts as
        #    "updated" only if a value actually differs (IS DISTINCT FROM),
        #    which is what makes a pure re-run report updated=0.
        inserted, updated = con.execute(
            """
            SELECT
              SUM(CASE WHEN c.order_id IS NULL THEN 1 ELSE 0 END),
              SUM(CASE WHEN c.order_id IS NOT NULL AND (
                    c.customer_id IS DISTINCT FROM b.customer_id
                 OR c.order_date  IS DISTINCT FROM b.order_date
                 OR c.city        IS DISTINCT FROM b.city
                 OR c.product     IS DISTINCT FROM b.product
                 OR c.quantity    IS DISTINCT FROM b.quantity
                 OR c.unit_price  IS DISTINCT FROM b.unit_price
                 OR c.status      IS DISTINCT FROM b.status
                 OR c.updated_at  IS DISTINCT FROM b.updated_at
                  ) THEN 1 ELSE 0 END)
            FROM clean_batch b
            LEFT JOIN clean_orders c USING (order_id)
            """
        ).fetchone()
        inserted = int(inserted or 0)
        updated = int(updated or 0)
        unchanged = int(batch_rows) - inserted - updated

        con.execute(
            """
            INSERT INTO clean_orders
            SELECT * FROM clean_batch
            ON CONFLICT (order_id) DO UPDATE SET
                customer_id = excluded.customer_id,
                order_date  = excluded.order_date,
                city        = excluded.city,
                product     = excluded.product,
                quantity    = excluded.quantity,
                unit_price  = excluded.unit_price,
                status      = excluded.status,
                updated_at  = excluded.updated_at
            """
        )

        summary = RunSummary(
            source_file=path.name,
            rows_read=len(rows),
            rows_inserted=inserted,
            rows_updated=updated,
            rows_unchanged=unchanged,
            rows_invalid=len(rows) - int(valid_rows),
            rows_duplicate=int(valid_rows) - int(batch_rows),
        )

        # 4. Run log: hash + counts, so any load can be audited later.
        con.execute(
            "INSERT INTO etl_run_log VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                run_id,
                started_at,
                path.name,
                file_hash,
                summary.rows_read,
                summary.rows_inserted,
                summary.rows_updated,
                summary.rows_unchanged,
                summary.rows_invalid,
                summary.rows_duplicate,
                "success",
            ],
        )
        con.execute("COMMIT")
        return summary
    except Exception:
        con.execute("ROLLBACK")
        raise


def run(input_path: Path, db_path: Path) -> list[RunSummary]:
    files = (
        sorted(input_path.glob("*.csv")) if input_path.is_dir() else [input_path]
    )
    if not files:
        raise FileNotFoundError(f"No CSV files found at {input_path}")
    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db_path))
    try:
        init_db(con)
        summaries = [load_file(con, f) for f in files]
        total = con.execute("SELECT COUNT(*) FROM clean_orders").fetchone()[0]
    finally:
        con.close()
    for s in summaries:
        print(s.as_line())
    print(f"clean_orders_total={total}")
    return summaries


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        default="data/sample/orders_2026-12-17.csv",
        help="Daily CSV file, or a directory of daily CSVs (loaded in name order)",
    )
    parser.add_argument("--db", default="data/warehouse.duckdb")
    args = parser.parse_args()
    run(Path(args.input), Path(args.db))


if __name__ == "__main__":
    main()
