import os
import pandas as pd
import logging
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

# Database connection
DB_CREDENTIALS = os.environ.get('master-analytics')
ENGINE = create_engine(f'postgresql+psycopg2://{DB_CREDENTIALS}')  
Session = sessionmaker(bind=ENGINE)

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')


def truncate_selected_tables(trunc_table):
    """Truncates specified PostgreSQL tabl"""
    # Optional: whitelist table names to prevent abuse
    allowed_tables = {"wd_organization", "wd_user", "wd_consumption", "wd_task",
                      "wd_analysis", "wd_analysis_source", "wd_analysis_signed", 
                      "wd_subscription", "wd_patient", "wd_organization_participant", 
                      "wd_study", "wd_account", "wd_authentication"}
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

tables_to_truncate = ["wd_organization", "wd_user", "wd_consumption", "wd_task",
                      "wd_analysis", "wd_analysis_source", "wd_analysis_signed", 
                      "wd_subscription", "wd_patient", "wd_organization_participant", 
                      "wd_study", "wd_account", "wd_authentication"]
for table in tables_to_truncate:
    truncate_selected_tables(table)
