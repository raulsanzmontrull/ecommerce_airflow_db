"""
DAG for creating a PostgreSQL table and loading MercadoLibre item data.

This DAG performs the following tasks:
1. Logs the start of the table creation process
2. Creates the 'mercadolibre_items' table if it doesn't exist
3. Fetches item data from the MercadoLibre API
4. Loads the fetched data into the PostgreSQL table

Usage:
    This DAG is automatically scheduled to run daily via Airflow.
    It can also be triggered manually through the Airflow UI.
"""

from datetime import datetime, timedelta
from typing import Dict, Any

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.dates import days_ago
from airflow.utils.context import Context

import logging
import subprocess
import sys

from operators.PostgresFileOperator import PostgresFileOperator


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# DAG configuration constants
DAG_ID: str = "create_db_postgres"
DAG_DESCRIPTION: str = "DAG to create mercadolibre_items table and load API data into PostgreSQL"
SCHEDULE_INTERVAL: str = "@daily"

# Table and file paths
TABLE_NAME: str = "mercadolibre_items"
OUTPUT_FILE_PATH: str = "/opt/airflow/output.tsv"

# MercadoLibre category to fetch
CATEGORY_ID: str = "MLA1577"


# Default DAG arguments
DEFAULT_ARGS: Dict[str, Any] = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}


# SQL statement to create the mercadolibre_items table
CREATE_TABLE_SQL: str = f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
        id VARCHAR(30),
        title VARCHAR(255),
        price VARCHAR(10),
        sold_quantity VARCHAR(20),
        thumbnail VARCHAR(255),
        created_date VARCHAR(32),
        PRIMARY KEY(id, created_date)
    )
"""


def log_task_status(**context: Context) -> None:
    """
    Log the start of the table creation task.

    This function is called at the beginning of the DAG to provide
    visibility into the task execution start.

    Args:
        **context: Airflow context dictionary containing task information.
    """
    logger.info("Starting DAG: Create PostgreSQL table and load MercadoLibre data")
    logger.info(f"Target table: {TABLE_NAME}")
    logger.info(f"Source category: {CATEGORY_ID}")


def fetch_and_write_data() -> None:
    """
    Fetch item data from MercadoLibre API and save to TSV file.

    This function executes the get_info_from_mercadolibre_api.py script
    to retrieve the latest items from the specified category.

    Raises:
        subprocess.CalledProcessError: If the API script fails.
        FileNotFoundError: If the DAG script is not found.
    """
    script_path = "/opt/airflow/dags/get_info_from_mercadolibre_api.py"

    logger.info(f"Fetching data from MercadoLibre API for category: {CATEGORY_ID}")

    try:
        result = subprocess.run(
            [
                sys.executable,  # Use the current Python interpreter
                script_path,
                '--category', CATEGORY_ID,
                '--output_file', OUTPUT_FILE_PATH
            ],
            check=True,
            capture_output=True,
            text=True
        )
        logger.info(f"Successfully fetched and saved data to {OUTPUT_FILE_PATH}")
        logger.debug(f"Script output: {result.stdout}")

    except subprocess.CalledProcessError as e:
        logger.error(f"Failed to fetch data: {e.stderr}")
        raise
    except FileNotFoundError as e:
        logger.error(f"Script not found: {e}")
        raise


# Define the DAG
with DAG(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    description=DAG_DESCRIPTION,
    schedule_interval=SCHEDULE_INTERVAL,
    start_date=days_ago(1),
    catchup=False,
    tags=['etl', 'mercadolibre', 'postgres'],
) as dag:

    # Task 1: Log the start of the DAG
    log_task = PythonOperator(
        task_id='log_status',
        python_callable=log_task_status,
    )

    # Task 2: Create the PostgreSQL table
    create_table_task = PostgresOperator(
        task_id="create_table_postgres",
        postgres_conn_id="my_prod_db",
        sql=CREATE_TABLE_SQL,
    )

    # Task 3: Fetch data from MercadoLibre API
    fetch_data_task = PythonOperator(
        task_id='fetch_and_write_data',
        python_callable=fetch_and_write_data,
    )

    # Task 4: Load data from TSV file into PostgreSQL
    insert_data_task = PostgresFileOperator(
        task_id="insert_data_postgres",
        operation="write",
        config={"table_name": TABLE_NAME}
    )

    # Define task dependencies
    log_task >> create_table_task >> fetch_data_task >> insert_data_task
