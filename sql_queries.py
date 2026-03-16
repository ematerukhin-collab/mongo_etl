import os
import pandas as pd
import logging
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

# Database connection
DB_CREDENTIALS = os.environ.get('master-analytics')
ENGINE = create_engine(f'postgresql+psycopg2://{DB_CREDENTIALS}')
Session = sessionmaker(bind=ENGINE)

def upload_to_postgresql(file_path, table_name, dtype=None):
    """Uploads CSV data into PostgreSQL."""
    try:
        df = pd.read_csv(file_path, dtype=dtype) if dtype else pd.read_csv(file_path)
        with Session() as session:
            df.to_sql(table_name, ENGINE, if_exists='append', index=False)
        logging.info(f"Uploaded {len(df)} records into '{table_name}'.")
        return True
    except Exception as e:
        logging.error(f"Failed to upload data to '{table_name}': {e}")
        return False
    
def truncate_selected_tables(trunc_table):
    """Truncates specified PostgreSQL tabl"""
    # Optional: whitelist table names to prevent abuse
    allowed_tables = {"wd_organization", "wd_user", "wd_consumption", "wd_task",
                      "wd_analysis", "wd_analysis_source", "wd_analysis_signed",
                      "wd_subscription", "wd_patient", "wd_organization_participant",
                      "wd_study", "wd_account", "wd_authentication",
                      "ts_dc_consultation", "ts_dc_consultation_stage_score"}
    # Check if the table is in the allowed list
    if trunc_table not in allowed_tables:
        logging.warning(f"Skipping invalid table: {trunc_table}")
        return
    
    truncate_sql = f"TRUNCATE TABLE {trunc_table} CASCADE;"
    try:
        with ENGINE.connect() as conn:
            conn.execution_options(isolation_level="AUTOCOMMIT").execute(text(truncate_sql))
            logging.info(f"Table '{trunc_table}' truncated with CASCADE.")
    except Exception as e:
        logging.error(f"Error truncating table '{trunc_table}': {e}")

# the function should return result of the query
def check_if_not_empty(table):
    check_sql = f"select count(*) from {table} limit 10;"
    try:
        with ENGINE.connect() as conn:
            result = conn.execute(text(check_sql))
            count = result.scalar()
            logging.info(f"Table '{table}' contains {count} records.")
            return count
    except Exception as e:
        logging.error(f"Error checking if table '{table}' is empty: {e}")
        return None


def replace_prod_from_stage(stage_table, prod_table):
    """Replaces prod table contents from stage in a single transaction.
    TRUNCATE + bulk INSERT is faster than UPSERT (no conflict-checking overhead).
    Views on prod remain intact since the table name never changes.
    """
    try:
        with ENGINE.begin() as conn:
            conn.execute(text(f"TRUNCATE TABLE {prod_table}"))
            conn.execute(text(f"INSERT INTO {prod_table} SELECT * FROM {stage_table}"))
        logging.info(f"Replaced '{prod_table}' from '{stage_table}'.")
    except Exception as e:
        logging.error(f"Error replacing '{prod_table}' from '{stage_table}': {e}")
        raise
