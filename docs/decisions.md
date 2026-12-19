# Design notes — idempotent batch ETL

Personal / portfolio project (Week 2). Synthetic data only.

## The interview story in one line

"A re-runnable pipeline: raw file to staging, SQL transform to a validated
batch, upsert on the business key, and a run log with the file hash — so
replaying a day is safe and auditable."

## Why each piece exists

- **Staging (all VARCHAR):** separates "did the file arrive intact?" from
  "is the data valid?". If the transform has a bug, fix the SQL and replay
  from staging; the source system never has to resend.
- **Validation in the transform:** `TRY_CAST` + explicit rules (quantity > 0,
  price >= 0, known status, parseable date). Bad rows are counted in the run
  log instead of crashing the load or silently entering the clean table.
- **De-duplication before upsert:** the same `order_id` can appear twice in
  one file. `ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at
  DESC)` keeps the freshest version.
- **Upsert on `order_id`:** `INSERT ... ON CONFLICT DO UPDATE` makes the
  load converge to the same state no matter how many times it runs.
- **Change detection with `IS DISTINCT FROM`:** distinguishes a real update
  from a re-run touching identical values, so run-log counts stay honest.
- **Run log with SHA-256:** proves exactly which file version produced which
  counts — the first thing you want when someone asks "why did the numbers
  change?".

## What I would do next at larger scale

Quarantine invalid rows with failure reasons, partition staging by load date,
add a watermark for incremental files, and schedule it (Airflow) with a
freshness check. Each of those is a later week in this series.
