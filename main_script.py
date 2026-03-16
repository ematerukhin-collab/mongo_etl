from datetime import datetime
import asyncio
import pandas as pd
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import sys
import traceback


from log_config import setup_logger
from log_cleanup import clean_logs
from sql_queries import (
    upload_to_postgresql, truncate_selected_tables, check_if_not_empty,
    replace_prod_from_stage)
from mongo_queries import (
    fetch_mongodb_data, mongo_organization_data, mongo_account_data,
    mongo_subscription_data, mongo_patient_data, mongo_user_data,
    mongo_study_data, mongo_analysis_data, mongo_analysis_source_data,
    mongo_analysis_sign_data, mongo_consumption, mongo_task,
    mongo_organization_participant, mongo_authentication,
    ts_dc_consultation_data, ts_dc_consultation_stage_score_data
)
from telegram_alarm import send_error_to_telegram

main_directory = r"G:\Shared drives\Analytics Dev\ETL"
REGIONS = ["US", "CA", "EU"]

# Setup temp directory
TEMP_DIR = Path(f"{main_directory}/Temp")
TEMP_DIR.mkdir(parents=True, exist_ok=True)

logs_directory = f"{main_directory}/Logs"


# Save DataFrame to CSV
def save_to_csv(df, file_path: Path, logger):
    df.to_csv(file_path, index=False, encoding="utf-8")
    logger.info(f"Saved {len(df)} records to {file_path}")


# Extract data from multiple regions and save to CSV
def extract_and_save_to_csv_multi_region(limit_date_ts, regions, db_name, collection_name, pipeline_func, file_path: Path, logger):
    logger.info(f"Extracting from: {collection_name} across regions: {regions}")
    all_dfs = []

    pipeline = pipeline_func(limit_date_ts)

    for region in regions:
        logger.info(f"Trying region: {region}")
        df = fetch_mongodb_data(pipeline, collection_name, db_name, [region])

        if not df.empty:
            df.drop(columns=['_id'], errors='ignore', inplace=True)
            df["cluster"] = region
            all_dfs.append(df)
            logger.info(f"Found {len(df)} records in region {region}")
        else:
            logger.error(f"No data found in region {region}")

    if not all_dfs:
        logger.warning(f"No data for {collection_name} in any region. Skipping.")
        return

    # Combine all dataframes
    combined_df = pd.concat(all_dfs, ignore_index=True)

    if 'deleted_at' in combined_df.columns:
        combined_df["deleted_at"] = combined_df["deleted_at"].astype(object)
        combined_df.loc[combined_df["deleted_at"] == pd.Timestamp("1970-01-01"), "deleted_at"] = None

    if {'analysis_id', 'source_study_id'}.issubset(combined_df.columns):
        combined_df['uid'] = combined_df['analysis_id'] + combined_df['source_study_id']

    if {'analysis_id', 'signed_by'}.issubset(combined_df.columns):
        combined_df['sign_id'] = combined_df['analysis_id'] + combined_df['signed_by']

    save_to_csv(combined_df, file_path, logger)
    logger.info(f"Combined data from {len(all_dfs)} regions, total records: {len(combined_df)}")


# Upload CSV to PostgreSQL
def load_csv_to_postgresql(file_path: Path, destination_table: str, logger):
    if not file_path.exists():
        raise FileNotFoundError(f"{file_path} not found. Cannot upload to {destination_table}.")
    if destination_table == "wd_patient":
        dt = {1: "string"}
    else:
        dt = None
    upload_to_postgresql(str(file_path), destination_table, dtype=dt)
    logger.info(f"Uploaded {file_path.name} to {destination_table}.")


# Clear TEMP_DIR after successful uploads
def clear_temp_folder(logger):
    """Clear all files in the TEMP_DIR directory after successful uploads"""
    try:
        logger.info(f"Clearing TEMP_DIR: {TEMP_DIR}")
        temp_files = list(TEMP_DIR.glob('*'))
        if not temp_files:
            logger.info("TEMP_DIR is already empty.")
            return

        files_deleted = 0
        for file_path in temp_files:
            if file_path.is_file():
                try:
                    file_path.unlink()
                    files_deleted += 1
                    logger.info(f"Deleted: {file_path.name}")
                except Exception as e:
                    logger.warning(f"Failed to delete {file_path.name}: {e}")

        logger.info(f"TEMP_DIR cleanup complete. Deleted {files_deleted} files from {TEMP_DIR}")

    except Exception as e:
        logger.error(f"Error during TEMP_DIR cleanup: {e}")


# Job list
# Each job is a tuple: (mongo_db, mongo_collection, pipeline_func, staging_table)
#   mongo_db         - MongoDB database to query
#   mongo_collection - MongoDB collection to query
#   pipeline_func    - function returning the aggregation pipeline (what/how to extract)
#   staging_table    - PostgreSQL staging table; prod table = {region}_{staging_table}

jobs = [
    ("core", "organizations", mongo_organization_data, "wd_organization"),
    ("billing", "accounts", mongo_account_data, "wd_account"),
    ("billing", "inventory", mongo_subscription_data, "wd_subscription"),
    ("core", "patients", mongo_patient_data, "wd_patient"),
    ("core", "users", mongo_user_data, "wd_user"),
    ("core", "organizations", mongo_organization_participant, "wd_organization_participant"),
    ("core", "studies", mongo_study_data, "wd_study"),
    ("core", "reports", mongo_analysis_data, "wd_analysis"),
    ("core", "reports", mongo_analysis_source_data, "wd_analysis_source"),
    ("core", "reports", mongo_analysis_sign_data, "wd_analysis_signed"),
    ("billing", "consumptions", mongo_consumption, "wd_consumption"),
    ("core", "reports", mongo_task, "wd_task"),
    ("authentication", "authentications", mongo_authentication, "wd_authentication"),
    ("scribe", "consultations", ts_dc_consultation_data, "ts_dc_consultation"),
    ("scribe", "consultations", ts_dc_consultation_stage_score_data, "ts_dc_consultation_stage_score"),
]


# Run extraction in parallel
def run_extraction(region, logger):
    limit_date_ts = int(datetime(2015, 1, 1).timestamp() * 1000)
    regions = [region]

    futures = []
    with ThreadPoolExecutor(max_workers=5) as executor:
        for db, collection, pipeline_func, table in jobs:
            csv_path = TEMP_DIR / f"{table}_data_cur.csv"
            future = executor.submit(
                extract_and_save_to_csv_multi_region,
                limit_date_ts,
                regions,
                db,
                collection,
                pipeline_func,
                csv_path,
                logger
            )
            futures.append((table, future))

        # Check for failures immediately as they complete
        for table, future in futures:
            try:
                future.result()
            except Exception as e:
                logger.error(f"Critical error during extraction for {table}: {e}")
                for remaining_table, remaining_future in futures:
                    if not remaining_future.done():
                        remaining_future.cancel()
                        logger.info(f"Cancelled extraction for {remaining_table}")
                raise

    logger.info("Extraction phase complete.")


# Run loading sequentially
def run_loading(logger):
    tables_to_truncate = [table for _, _, _, table in jobs]
    for table in tables_to_truncate:
        truncate_selected_tables(table)

    logger.info("Starting loading phase...")

    for _, _, _, table in jobs:
        csv_path = TEMP_DIR / f"{table}_data_cur.csv"
        load_csv_to_postgresql(csv_path, table, logger)
        logger.info(f"Successfully loaded {csv_path}.")

    logger.info("---------------------------------------Loading phase complete.-----------------------------------------------")

    logger.info("Starting TEMP_DIR cleanup...")
    clear_temp_folder(logger)
    logger.info("---------------------------------------TEMP_DIR cleanup complete.-----------------------------------------------")


def run_updating(region, logger):
    logger.info("Starting updating phase...")
    successful_updates = 0
    skipped_tables = 0

    for _, _, _, table in jobs:
        prod_table = f"{region.lower()}_{table}"
        count = check_if_not_empty(table)
        if count is None:
            logger.warning(f"Could not check '{table}'. Skipping.")
            skipped_tables += 1
            continue
        if count == 0:
            logger.warning(f"Stage '{table}' is empty. Skipping to protect prod data.")
            skipped_tables += 1
            continue
        replace_prod_from_stage(table, prod_table)
        logger.info(f"Replaced '{prod_table}' from '{table}'")
        successful_updates += 1

    logger.info(f"---------------------------------------Updating phase complete. Updated: {successful_updates}, Skipped: {skipped_tables}-----------------------------------------------")


def run_etl_for_region(region):
    """Run the full ETL pipeline for a single region."""
    log_name = f"{region.lower()}_etl"
    logger = setup_logger(logs_directory, log_name)
    logger.info(f"========== Starting ETL for region: {region} ==========")

    start_time = datetime.now()

    try:
        run_extraction(region, logger)
    except Exception as e:
        logger.error(f"Extraction failed for {region}: {e}")
        raise

    try:
        run_loading(logger)
    except Exception as e:
        logger.error(f"Loading failed for {region}: {e}")
        raise

    try:
        run_updating(region, logger)
    except Exception as e:
        logger.error(f"Updating failed for {region}: {e}")
        raise

    # Truncate staging tables after successful ETL
    tables_to_truncate = [table for _, _, _, table in jobs]
    for table in tables_to_truncate:
        truncate_selected_tables(table)

    # Clean up old ETL logs (older than 7 days)
    try:
        deleted = clean_logs(region.lower(), logs_directory, log_type="etl")
        if deleted:
            logger.info(f"Log cleanup removed {len(deleted)} old log file(s).")
        else:
            logger.info("Log cleanup: no old ETL logs to remove.")
    except Exception as e:
        logger.warning(f"Log cleanup failed (non-fatal): {e}")

    elapsed = datetime.now() - start_time
    total_seconds = int(elapsed.total_seconds())
    hh, mm, ss = total_seconds // 3600, (total_seconds % 3600) // 60, total_seconds % 60
    logger.info(f"========== ETL for {region} COMPLETED in {hh:02d}:{mm:02d}:{ss:02d} ==========")


# Main
if __name__ == "__main__":
    failed_regions = []

    for region in REGIONS:
        try:
            run_etl_for_region(region)
        except Exception as e:
            failed_regions.append(region)
            error_message = f"""
ETL failed for region: {region}
Error: {e}
Traceback: {traceback.format_exc()}
"""
            asyncio.run(send_error_to_telegram(error_message))

    if failed_regions:
        print(f"ETL completed with failures in regions: {', '.join(failed_regions)}")
        sys.exit(1)
    else:
        print(f"ETL completed successfully for all regions: {', '.join(REGIONS)}")
