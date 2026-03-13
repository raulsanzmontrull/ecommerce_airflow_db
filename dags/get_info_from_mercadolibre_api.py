"""
DAG module for fetching item data from the MercadoLibre API.

This module provides functionality to retrieve the most relevant items from a given
MercadoLibre category and save them to a TSV file.

Usage:
    python get_info_from_mercadolibre_api.py [--category CATEGORY] [--output_file FILE_PATH]

Example:
    python get_info_from_mercadolibre_api.py --category MLA1577 --output_file /opt/airflow/output.tsv
"""

from datetime import datetime
from typing import Any, Dict, List, Optional
import argparse
import csv
import json
import logging
import requests


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# Keys to extract from MercadoLibre API response and their default values
KEYS_TO_EXTRACT: Dict[str, Any] = {
    'id': None,
    'title': None,
    'price': 0,
    'sold_quantity': 0,
    'thumbnail': None
}

# Default output file path
DEFAULT_OUTPUT_FILE: str = '/opt/airflow/output.tsv'

# Default category to fetch
DEFAULT_CATEGORY: str = 'MLA1577'

# MercadoLibre API base URL
MELI_API_BASE_URL: str = 'https://api.mercadolibre.com'


def get_value_from_item_key(item: Dict[str, Any], key: str) -> Any:
    """
    Extract a value from a dictionary item, returning None if the key doesn't exist.

    Args:
        item: Dictionary containing item data from the API response.
        key: The key to extract from the item.

    Returns:
        The value associated with the key, or None if the key doesn't exist.
    """
    return item.get(key, None)


def fetch_items_from_category(category: str) -> List[Dict[str, Any]]:
    """
    Fetch the most relevant items from a MercadoLibre category.

    Args:
        category: The MercadoLibre category ID (e.g., 'MLA1577').

    Returns:
        A list of item dictionaries from the API response.

    Raises:
        requests.RequestException: If the API request fails.
        json.JSONDecodeError: If the response cannot be parsed as JSON.
    """
    url = f"{MELI_API_BASE_URL}/sites/MLA/search?category={category}#json"
    logger.info(f"Fetching items from category: {category}")

    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
    except requests.RequestException as e:
        logger.error(f"Failed to fetch data from MercadoLibre API: {e}")
        raise

    try:
        response_json = json.loads(response.text)
    except json.JSONDecodeError as e:
        logger.error(f"Failed to parse API response as JSON: {e}")
        raise

    results = response_json.get("results", [])
    logger.info(f"Retrieved {len(results)} items from category {category}")

    return results


def transform_items_to_output_format(items: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Transform raw API items into the output format with only required fields.

    Args:
        items: List of raw item dictionaries from the API.

    Returns:
        List of transformed item dictionaries with extracted fields and timestamp.
    """
    current_datetime = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    transformed_items = [
        {
            **{key: get_value_from_item_key(item, key) for key in KEYS_TO_EXTRACT.keys()},
            'created_date': current_datetime
        }
        for item in items
    ]

    return transformed_items


def save_items_to_tsv(items: List[Dict[str, Any]], output_file_path: str) -> None:
    """
    Save the transformed items to a TSV file.

    Args:
        items: List of item dictionaries to save.
        output_file_path: Path to the output TSV file.
    """
    fieldnames = list(KEYS_TO_EXTRACT.keys()) + ['created_date']

    logger.info(f"Writing {len(items)} items to {output_file_path}")

    with open(output_file_path, 'w', newline='') as output_file:
        dict_writer = csv.DictWriter(
            output_file,
            fieldnames=fieldnames,
            delimiter='\t'
        )
        dict_writer.writeheader()
        dict_writer.writerows(items)

    logger.info(f"Successfully wrote {len(items)} items to {output_file_path}")


def get_most_relevant_items_from_category(
    category: str = DEFAULT_CATEGORY,
    output_file_path: str = DEFAULT_OUTPUT_FILE
) -> None:
    """
    Main function to fetch, transform, and save items from a MercadoLibre category.

    This function retrieves the most relevant items from the specified category,
    extracts the required fields, adds a timestamp, and saves the results to a TSV file.

    Args:
        category: The MercadoLibre category ID to fetch items from.
        output_file_path: Path where the output TSV file will be saved.

    Example:
        >>> get_most_relevant_items_from_category('MLA1577', '/opt/airflow/output.tsv')
    """
    items = fetch_items_from_category(category)
    transformed_items = transform_items_to_output_format(items)

    # Log the JSON output for debugging purposes
    json_output = json.dumps(transformed_items, indent=4)
    print(json_output)

    save_items_to_tsv(transformed_items, output_file_path)


def parse_arguments() -> argparse.Namespace:
    """
    Parse command-line arguments.

    Returns:
        Parsed arguments namespace containing category and output_file.
    """
    parser = argparse.ArgumentParser(
        description='Fetch most relevant items from MercadoLibre category.',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s                                    # Use defaults (MLA1577 category)
  %(prog)s --category MLA1577                 # Specify a different category
  %(prog)s --output_file /data/output.tsv    # Specify custom output file
        """
    )
    parser.add_argument(
        '--category',
        type=str,
        default=DEFAULT_CATEGORY,
        help=f'Category ID to fetch items from (default: {DEFAULT_CATEGORY})'
    )
    parser.add_argument(
        '--output_file',
        type=str,
        default=DEFAULT_OUTPUT_FILE,
        help=f'Output file path for TSV (default: {DEFAULT_OUTPUT_FILE})'
    )

    return parser.parse_args()


if __name__ == "__main__":
    args = parse_arguments()
    get_most_relevant_items_from_category(args.category, args.output_file)
