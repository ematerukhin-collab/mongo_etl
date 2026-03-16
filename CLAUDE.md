# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What This Is

Batch ETL pipeline that extracts data from MongoDB clusters across 5 regions (EU, US, RU, CA, AU), stages it as CSVs, loads into PostgreSQL staging tables, then atomically replaces production tables.

## Running the ETL

```bash
# Run the full pipeline for a single region (region is hardcoded in main_script.py line 22)
python main_script.py
```

Change `region = "EU"` at the top of `main_script.py` to target a different region. There is no CLI argument for this — it must be edited in the file.

No `requirements.txt` exists. Dependencies: `pymongo`, `sqlalchemy`, `psycopg2`, `pandas`, `python-telegram-bot`.

No tests, no CI/CD, no linting configuration.

## Architecture

**Three-phase pipeline** orchestrated by `main_script.py`:

1. **Extraction** — `mongo_queries.py` defines 15 MongoDB aggregation pipelines. `fetch_mongodb_data()` runs them against regional clusters. Extraction runs in parallel via `ThreadPoolExecutor(max_workers=5)`. Results saved as CSVs to `Temp/`.

2. **Loading** — `sql_queries.py` truncates staging tables (`wd_*`), then bulk-inserts from CSVs via `pandas.to_sql()`. CSVs are deleted after successful load.

3. **Updating** — `replace_prod_from_stage()` does atomic `TRUNCATE + INSERT INTO {prod} SELECT * FROM {stage}` inside a single transaction. Production tables are named `{region}_{stage_table}` (e.g., `eu_wd_organization`). Staging tables are truncated again after the update completes.

**Error handling**: Any failure in extraction, loading, or updating calls `sys.exit(1)`. Cleanup failures (temp files, old logs) are non-fatal.

## Key Modules

| File | Purpose |
|---|---|
| `main_script.py` | Orchestrator. The `jobs` list (line 174) defines all 15 extraction-to-table mappings as `(db, collection, pipeline_func, staging_table)` tuples. |
| `mongo_queries.py` | MongoDB connection logic with sec-1 → sec-2 → prim failover. 15 pipeline functions. |
| `sql_queries.py` | PostgreSQL operations. Table whitelist in `truncate_selected_tables()` prevents arbitrary truncation. |
| `telegram_alarm.py` | Sends error notifications to Telegram on connection failures. |
| `log_config.py` | Daily log files in `Logs/`, 7-day retention via `log_cleanup.py`. |

## MongoDB Connections

Connection URIs come from environment variables following the pattern `white-mongo-{region}-{variant}`:
- `white-mongo-eu-sec-1`, `white-mongo-eu-sec-2`, `white-mongo-eu-prim`
- Same pattern for `us`, `ru`, `ca`, `anz` (AU uses `anz`)

Failover order: secondary-1 → secondary-2 → primary.

## PostgreSQL

Connection string from env var `master-analytics`, used as: `postgresql+psycopg2://{credentials}`.

**Staging tables** (15 total): `wd_organization`, `wd_account`, `wd_subscription`, `wd_patient`, `wd_user`, `wd_organization_participant`, `wd_study`, `wd_analysis`, `wd_analysis_source`, `wd_analysis_signed`, `wd_consumption`, `wd_task`, `wd_authentication`, `ts_dc_consultation`, `ts_dc_consultation_stage_score`.

**Production tables**: `{region}_` prefix added (e.g., `eu_wd_organization`).

## Source MongoDB Databases & Collections

- `core`: organizations, patients, users, studies, reports
- `billing`: accounts, inventory (subscriptions), consumptions
- `authentication`: authentications
- `scribe`: consultations (Transcriptor/DC feature)

## Special Data Handling

- `wd_patient` table: column index 1 forced to `string` dtype during CSV read
- `deleted_at` columns: epoch `1970-01-01` values are replaced with `NULL`
- `uid` composite key: generated as `analysis_id + source_study_id` (for `wd_analysis_source`)
- `sign_id` composite key: generated as `analysis_id + signed_by` (for `wd_analysis_signed`)

## Version History

Historical versions are in `2.1/` through `2.4/` directories. Current code lives at root level. Version 2.4 was a major refactor that replaced 15 per-table UPSERT functions with the single `replace_prod_from_stage()` atomic operation.
