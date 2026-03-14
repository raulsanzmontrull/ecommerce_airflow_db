"""
Custom Airflow operator for reading from and writing to PostgreSQL files.

This module provides the PostgresFileOperator class, which extends BaseOperator
to enable bulk loading of TSV files into PostgreSQL tables.

Usage:
    In an Airflow DAG:
        PostgresFileOperator(
            task_id='load_data',
            operation='write',
            config={'table_name': 'my_table'}
        )
"""

import logging
import os
from typing import Any, Dict, Optional

from airflow.models.baseoperator import BaseOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.decorators import apply_defaults


# Configure logging for this module
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# Default configuration values
DEFAULT_ENV_FILE: str = '/opt/airflow/config/.env'
DEFAULT_INPUT_FILE: str = '/opt/airflow/output.tsv'
POSTGRES_CONN_ID: str = 'my_prod_db'


class PostgresFileOperator(BaseOperator):
    """
    An Airflow operator for reading from and writing to PostgreSQL using file operations.

    This operator supports:
    - Writing (bulk loading) TSV files into PostgreSQL tables
    - Reading data from PostgreSQL tables to files (not yet implemented)

    Attributes:
        operation: The operation to perform ('write' or 'read').
        config: Configuration dictionary containing table_name and other options.
    """

    @apply_defaults
    def __init__(
        self,
        operation: str,
        config: Optional[Dict[str, Any]] = None,
        *args,
        **kwargs
    ) -> None:
        """
        Initialize the PostgresFileOperator.

        Args:
            operation: The operation to perform ('write' or 'read').
            config: Configuration dictionary. Must contain 'table_name' for write operations.
            *args: Additional positional arguments passed to BaseOperator.
            **kwargs: Additional keyword arguments passed to BaseOperator.
        """
        super(PostgresFileOperator, self).__init__(*args, **kwargs)
        self.operation = operation
        self.config = config or {}

        self._load_environment_variables()
        self.postgres_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

        logger.debug(f"Initialized PostgresFileOperator with operation: {operation}")

    def execute(self, context: Dict[str, Any]) -> None:
        """
        Execute the configured operation.

        This method is called by Airflow when the task is executed.
        It routes to the appropriate operation based on the configuration.

        Args:
            context: Airflow context dictionary containing task instance and runtime info.

        Raises:
            ValueError: If an unsupported operation is specified.
        """
        logger.info(f"Executing PostgresFileOperator with operation: {self.operation}")

        if self.operation == "write":
            self._write_to_postgres_table()
        elif self.operation == "read":
            self._read_from_postgres_table()
        else:
            error_msg = f"Unsupported operation: {self.operation}"
            logger.error(error_msg)
            raise ValueError(error_msg)

    def _write_to_postgres_table(self) -> None:
        """
        Bulk load data from a TSV file into the configured PostgreSQL table.

        This method reads the TSV file specified in DEFAULT_INPUT_FILE and
        bulk loads its contents into the table specified in the config.

        Raises:
            FileNotFoundError: If the input TSV file does not exist.
            Exception: If the bulk load operation fails.
        """
        table_name = self.config.get('table_name')
        file_path = self.config.get('file_path', DEFAULT_INPUT_FILE)

        if not table_name:
            error_msg = "Table name is required for write operations"
            logger.error(error_msg)
            raise ValueError(error_msg)

        logger.info(f"Starting bulk load into table '{table_name}' from file: {file_path}")

        if not os.path.exists(file_path):
            error_msg = f"Input file not found: {file_path}"
            logger.error(error_msg)
            raise FileNotFoundError(error_msg)

        try:
            self.postgres_hook.bulk_load(table_name, file_path)
            logger.info(f"Bulk load into table '{table_name}' completed successfully")

        except Exception as e:
            error_msg = f"Bulk load failed: {str(e)}"
            logger.error(error_msg)
            raise

    def _read_from_postgres_table(self) -> None:
        """
        Read data from a PostgreSQL table to a file.

        Note: This method is not yet implemented.
        """
        logger.warning("Read operation is not yet implemented")

    def _load_environment_variables(self, filepath: str = DEFAULT_ENV_FILE) -> None:
        """
        Load environment variables from a .env file.

        This method reads a .env file and sets environment variables
        for use by the PostgreSQL hook and other components.

        Args:
            filepath: Path to the .env file to load.

        Note:
            Lines starting with '#' are treated as comments and ignored.
            Empty lines are also ignored.
        """
        if not os.path.exists(filepath):
            logger.warning(f"Environment file not found: {filepath}")
            return

        logger.debug(f"Loading environment variables from: {filepath}")

        try:
            with open(filepath, 'r') as f:
                for line in f:
                    line = line.strip()
                    if line and not line.startswith('#'):
                        try:
                            key, value = line.split('=', 1)
                            os.environ[key.strip()] = value.strip()
                            logger.debug(f"Loaded env var: {key.strip()}")
                        except ValueError:
                            logger.warning(f"Skipping invalid line in .env file: {line}")

        except IOError as e:
            logger.error(f"Failed to read environment file: {e}")
            raise
