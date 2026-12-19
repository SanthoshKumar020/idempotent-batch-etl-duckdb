import csv
from pathlib import Path

import duckdb
import pytest

from src.etl import EXPECTED_COLUMNS, init_db, load_file

SAMPLE = Path("data/sample")


@pytest.fixture()
def con(tmp_path):
    connection = duckdb.connect(str(tmp_path / "test.duckdb"))
    init_db(connection)
    yield connection
    connection.close()


def write_csv(path: Path, rows: list[dict[str, str]]) -> Path:
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=EXPECTED_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return path


def order(order_id="ORD-1", **overrides):
    row = {
        "order_id": order_id,
        "customer_id": "CUST-001",
        "order_date": "2026-12-17",
        "city": "Chennai",
        "product": "notebook",
        "quantity": "2",
        "unit_price": "199.00",
        "status": "placed",
        "updated_at": "2026-12-17 10:00:00",
    }
    row.update(overrides)
    return row


def test_first_load_counts(con):
    summary = load_file(con, SAMPLE / "orders_2026-12-17.csv")
    assert summary.rows_read == 109
    assert summary.rows_inserted == 100
    assert summary.rows_invalid == 4
    assert summary.rows_duplicate == 5
    total = con.execute("SELECT COUNT(*) FROM clean_orders").fetchone()[0]
    assert total == 100


def test_rerun_same_file_is_idempotent(con):
    load_file(con, SAMPLE / "orders_2026-12-17.csv")
    second = load_file(con, SAMPLE / "orders_2026-12-17.csv")
    assert second.rows_inserted == 0
    assert second.rows_updated == 0
    assert second.rows_unchanged == 100
    total, distinct_ids = con.execute(
        "SELECT COUNT(*), COUNT(DISTINCT order_id) FROM clean_orders"
    ).fetchone()
    assert total == distinct_ids == 100


def test_next_day_inserts_new_and_updates_existing(con):
    load_file(con, SAMPLE / "orders_2026-12-17.csv")
    summary = load_file(con, SAMPLE / "orders_2026-12-18.csv")
    assert summary.rows_read == 37
    assert summary.rows_inserted == 25
    assert summary.rows_updated == 10
    assert summary.rows_invalid == 2
    total = con.execute("SELECT COUNT(*) FROM clean_orders").fetchone()[0]
    assert total == 125


def test_duplicate_in_file_latest_updated_at_wins(con, tmp_path):
    path = write_csv(
        tmp_path / "orders.csv",
        [
            order(status="placed", updated_at="2026-12-17 10:00:00"),
            order(status="delivered", updated_at="2026-12-17 18:00:00"),
        ],
    )
    summary = load_file(con, path)
    assert summary.rows_duplicate == 1
    status = con.execute(
        "SELECT status FROM clean_orders WHERE order_id = 'ORD-1'"
    ).fetchone()[0]
    assert status == "delivered"


def test_invalid_rows_are_skipped_not_loaded(con, tmp_path):
    path = write_csv(
        tmp_path / "orders.csv",
        [
            order("ORD-1"),
            order("ORD-2", quantity="0"),
            order("ORD-3", status="lost"),
            order("ORD-4", order_date="not-a-date"),
        ],
    )
    summary = load_file(con, path)
    assert summary.rows_invalid == 3
    assert summary.rows_inserted == 1


def test_messy_values_are_normalised(con, tmp_path):
    path = write_csv(
        tmp_path / "orders.csv",
        [order(city=" chennai ", status=" SHIPPED ")],
    )
    load_file(con, path)
    city, status = con.execute(
        "SELECT city, status FROM clean_orders WHERE order_id = 'ORD-1'"
    ).fetchone()
    assert (city, status) == ("Chennai", "shipped")


def test_staging_keeps_raw_rows_and_run_log_is_written(con):
    load_file(con, SAMPLE / "orders_2026-12-17.csv")
    load_file(con, SAMPLE / "orders_2026-12-17.csv")
    staged = con.execute("SELECT COUNT(*) FROM staging_orders").fetchone()[0]
    assert staged == 109  # latest version of the file, not doubled
    runs = con.execute(
        "SELECT rows_inserted, status FROM etl_run_log ORDER BY started_at"
    ).fetchall()
    assert [r[0] for r in runs] == [100, 0]
    assert all(r[1] == "success" for r in runs)


def test_changed_row_counts_as_update_not_insert(con, tmp_path):
    load_file(con, write_csv(tmp_path / "a.csv", [order()]))
    summary = load_file(
        con,
        write_csv(
            tmp_path / "b.csv",
            [order(status="shipped", updated_at="2026-12-18 09:00:00")],
        ),
    )
    assert summary.rows_inserted == 0
    assert summary.rows_updated == 1


def test_wrong_header_fails_loudly(con, tmp_path):
    path = tmp_path / "bad.csv"
    path.write_text("order_id,amount\nORD-1,10\n", encoding="utf-8")
    with pytest.raises(ValueError, match="expected columns"):
        load_file(con, path)
