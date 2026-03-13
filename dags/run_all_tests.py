"""
DAG for running all unit tests in the tests directory.

This DAG provides a scheduled task that executes all Python unit tests
using the unittest framework. It's designed to run daily to ensure
the codebase remains stable and all tests pass.

Usage:
    This DAG is automatically scheduled to run daily via Airflow.
    It can also be triggered manually through the Airflow UI.

Prerequisites:
    - The 'tests' directory must exist at /opt/airflow/tests
    - All test files must follow the naming convention: test_*.py
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator


# DAG configuration constants
DAG_ID: str = "run_all_tests"
DAG_DESCRIPTION: str = "DAG to run all unit tests in the tests directory"
SCHEDULE_INTERVAL: timedelta = timedelta(days=1)

# Test configuration
TEST_DIRECTORY: str = "/opt/airflow/tests"
TEST_PATTERN: str = "test_*.py"


# Default DAG arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}


# Define the DAG
dag = DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    description=DAG_DESCRIPTION,
    schedule_interval=SCHEDULE_INTERVAL,
    tags=['testing', 'unit-tests'],
)


# Task to run all unit tests
# Uses Python's unittest framework with discover mode
# -s: specifies the directory to search for tests
# -p: specifies the test file pattern (default is test*.py)
run_tests = BashOperator(
    task_id='run_tests',
    bash_command=f'python -m unittest discover -s {TEST_DIRECTORY} -p "{TEST_PATTERN}"',
    dag=dag,
)
