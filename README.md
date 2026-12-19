# Idempotent Batch ETL — daily CSV → staging → clean (DuckDB)

> **Personal / portfolio project** — Week 2 of building in public as a junior
> data engineer. Synthetic data only; not production experience.

## What

A small batch ETL that loads a daily orders CSV into DuckDB in three layers:

1. **Staging** (`staging_orders`) — the raw file, all `VARCHAR`, with source
   file name, batch id and original row number.
2. **Clean** (`clean_orders`) — typed, validated, one row per `order_id`.
3. **Run log** (`etl_run_log`) — one row per file per run: SHA-256 of the
   file plus rows read / inserted / updated / unchanged / invalid / duplicate.

**Idempotent** means: run the same daily file twice (or ten times) and the
clean table does not change — no duplicates, no double-counted revenue.

## Why

Batch jobs get re-run in real life: a scheduler retries, a file arrives late,
someone replays yesterday's load after a fix. If a re-run duplicates rows,
every downstream number is quietly wrong. This project proves the standard
defence: staging + validation + de-duplication + upsert on the business key +
a run log you can audit.

## Architecture

```mermaid
flowchart LR
    A["Daily orders CSV<br/>data/sample/"] --> B["staging_orders<br/>raw VARCHAR + batch_id"]
    B --> C["SQL transform<br/>trim / cast / validate / dedupe"]
    C --> D["clean_orders<br/>PK: order_id, upsert"]
    C --> E["etl_run_log<br/>file hash + counts"]
```

## How to run

```bash
pip install -r requirements.txt

# Load day 1, then run the SAME file again — the second run must be a no-op
python -m src.etl --input data/sample/orders_2026-12-17.csv --db data/warehouse.duckdb
python -m src.etl --input data/sample/orders_2026-12-17.csv --db data/warehouse.duckdb

# Load day 2 (new orders + updates to day-1 orders)
python -m src.etl --input data/sample/orders_2026-12-18.csv --db data/warehouse.duckdb

# Tests + lint
pytest -q
ruff check src tests
```

`--input` also accepts a directory; daily files load in file-name order.
Sample data is synthetic and regenerable: `python -m src.generate_sample_data`.

## Output (actual run, local DuckDB, synthetic sample)

```text
file=orders_2026-12-17.csv rows_read=109 inserted=100 updated=0 unchanged=0 invalid=4 duplicates_in_file=5
clean_orders_total=100
file=orders_2026-12-17.csv rows_read=109 inserted=0 updated=0 unchanged=100 invalid=4 duplicates_in_file=5
clean_orders_total=100
file=orders_2026-12-18.csv rows_read=37 inserted=25 updated=10 unchanged=0 invalid=2 duplicates_in_file=0
clean_orders_total=125
```

The day-1 file deliberately contains 5 duplicate rows (same `order_id`, later
`updated_at`) and 4 invalid rows (zero quantity, negative price, unknown
status, unparseable date), plus messy values like `" chennai "` and
`" SHIPPED "` that the transform normalises. 9 pytest tests cover the
re-run, the next-day update, in-file duplicates, invalid rows, staging and
the run log; CI re-runs the smoke check above on every push/PR.

## Decisions

- **DuckDB, not Postgres** — zero setup, single file, runs in CI in seconds;
  the SQL (staging, `ROW_NUMBER` de-dupe, `ON CONFLICT` upsert,
  `IS DISTINCT FROM` change detection) is the transferable part.
- **Staging as all-VARCHAR** — the raw file lands exactly as received, so a
  transform bug can be replayed from staging without asking for the file again.
- **Count before upsert** — inserted/updated/unchanged are computed by
  comparing the batch to `clean_orders` first, so "updated" only counts rows
  whose values actually changed. That is what makes a pure re-run report
  `updated=0` instead of "updated everything".
- **Latest `updated_at` wins** for duplicates inside one file; ties go to the
  later row in the file.

## Bug fixed while building

The first version used `INITCAP()` to normalise city names — DuckDB does not
have that function, so the first run failed with a catalog error. Fixed in
plain SQL: `UPPER(SUBSTR(TRIM(city), 1, 1)) || LOWER(SUBSTR(TRIM(city), 2))`.
Lesson: SQL dialects differ; run the transform, don't assume it.

## Limitations

- Invalid rows are counted and skipped, not quarantined with reasons
  (that is a later week's project).
- One file = one transaction; a very large file would need chunking.
- City normalisation assumes single-word city names.
- No scheduler — the CLI is what Airflow/cron would call; orchestration is a
  later week.

## Layout

```text
src/etl.py                  pipeline CLI + load logic
src/generate_sample_data.py seeded synthetic CSV generator
sql/01_schema.sql           staging / clean / run-log tables
sql/02_clean_transform.sql  trim, cast, validate, de-duplicate
tests/test_etl.py           9 tests, incl. the idempotent re-run
data/sample/                synthetic daily CSVs
config/settings.json        default input / db path
docs/decisions.md           design notes
```

MIT licensed.
