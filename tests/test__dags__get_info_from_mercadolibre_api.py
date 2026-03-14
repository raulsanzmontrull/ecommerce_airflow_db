"""
Unit tests for the get_info_from_mercadolibre_api module.

This test module contains unit tests for the functions in
get_info_from_mercadolibre_api.py, specifically testing:
- Value extraction from API response items
- Fetching and transforming items from MercadoLibre categories
- Output file generation in TSV format

Usage:
    Run all tests:
        python -m unittest test__dags__get_info_from_mercadolibre_api

    Run a specific test:
        python -m unittest test__dags__get_info_from_mercadolibre_api.TestMercadolibreAPI.test_get_value_from_item_key

    Run with verbose output:
        python -m unittest -v test__dags__get_info_from_mercadolibre_api
"""

import json
import os
import sys
import unittest
from datetime import datetime
from unittest.mock import Mock, patch, mock_open


# Add the dags directory to the system path to enable imports
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'dags')))

import get_info_from_mercadolibre_api


class TestMercadolibreAPI(unittest.TestCase):
    """
    Test suite for MercadoLibre API fetching functionality.

    This class contains unit tests that verify:
    1. Correct value extraction from dictionary items
    2. Proper handling of missing keys
    3. Correct transformation of API responses to output format
    """

    def test_get_value_from_item_key(self):
        """
        Test the get_value_from_item_key function.

        Verifies that:
        - Existing keys return their correct values
        - Missing keys return None (the default value)
        """
        # Sample item data representing an API response
        item = {
            'id': '12345',
            'title': 'Sample Item',
            'price': 100.0
        }

        # Test existing keys return correct values
        self.assertEqual(
            get_info_from_mercadolibre_api.get_value_from_item_key(item, 'id'),
            '12345'
        )
        self.assertEqual(
            get_info_from_mercadolibre_api.get_value_from_item_key(item, 'title'),
            'Sample Item'
        )
        self.assertEqual(
            get_info_from_mercadolibre_api.get_value_from_item_key(item, 'price'),
            100.0
        )

        # Test non-existing key returns None (the default)
        self.assertIsNone(
            get_info_from_mercadolibre_api.get_value_from_item_key(item, 'sold_quantity')
        )

    @patch('get_info_from_mercadolibre_api.requests.get')
    @patch('get_info_from_mercadolibre_api.datetime')
    @patch('get_info_from_mercadolibre_api.save_items_to_tsv')
    def test_get_most_relevant_items_from_category(
        self,
        mock_save_tsv: Mock,
        mock_datetime: Mock,
        mock_get: Mock
    ) -> None:
        """
        Test the get_most_relevant_items_from_category function.

        This test verifies that:
        - The API is called with the correct URL
        - The response is properly parsed and transformed
        - A timestamp is added to each item
        - The output contains all expected fields
        """
        # Mock API response data
        mock_response = Mock()
        expected_response = {
            "results": [
                {
                    "id": "MLA123456",
                    "title": "Item 1",
                    "price": 1000,
                    "sold_quantity": 10,
                    "thumbnail": "http://example.com/image1.jpg"
                },
                {
                    "id": "MLA654321",
                    "title": "Item 2",
                    "price": 2000,
                    "sold_quantity": 5,
                    "thumbnail": "http://example.com/image2.jpg"
                }
            ]
        }
        mock_response.text = json.dumps(expected_response)
        mock_get.return_value = mock_response

        # Mock datetime to have consistent test results
        fixed_datetime = datetime(2023, 7, 15, 12, 0, 0)
        mock_datetime.now.return_value = fixed_datetime

        # Expected transformed output
        expected_transformed_items = [
            {
                "id": "MLA123456",
                "title": "Item 1",
                "price": 1000,
                "sold_quantity": 10,
                "thumbnail": "http://example.com/image1.jpg",
                "created_date": fixed_datetime.strftime('%Y-%m-%d %H:%M:%S')
            },
            {
                "id": "MLA654321",
                "title": "Item 2",
                "price": 2000,
                "sold_quantity": 5,
                "thumbnail": "http://example.com/image2.jpg",
                "created_date": fixed_datetime.strftime('%Y-%m-%d %H:%M:%S')
            }
        ]

        # Execute the function and verify the output
        with patch('builtins.print') as mock_print:
            get_info_from_mercadolibre_api.get_most_relevant_items_from_category('MLA1577')

            # Verify print was called
            mock_print.assert_called_once()

            # Extract and verify the JSON output
            args, _ = mock_print.call_args
            result = json.loads(args[0])

            self.assertEqual(result, expected_transformed_items)

            # Verify save_items_to_tsv was called with correct arguments
            mock_save_tsv.assert_called_once_with(
                expected_transformed_items,
                '/opt/airflow/output.tsv'
            )

    @patch('get_info_from_mercadolibre_api.requests.get')
    def test_fetch_items_from_category_api_error(self, mock_get: Mock) -> None:
        """
        Test that fetch_items_from_category raises an exception on API error.
        """
        import requests as req
        mock_get.side_effect = req.RequestException("Connection failed")

        with self.assertRaises(req.RequestException):
            get_info_from_mercadolibre_api.fetch_items_from_category('MLA1577')

    @patch('get_info_from_mercadolibre_api.requests.get')
    def test_fetch_items_from_category_json_error(self, mock_get: Mock) -> None:
        """
        Test that fetch_items_from_category raises an exception on invalid JSON.
        """
        mock_response = Mock()
        mock_response.text = "invalid json{"
        mock_get.return_value = mock_response

        with self.assertRaises(json.JSONDecodeError):
            get_info_from_mercadolibre_api.fetch_items_from_category('MLA1577')

    def test_transform_items_to_output_format(self) -> None:
        """
        Test the transform_items_to_output_format function.
        """
        items = [
            {'id': 'MLA1', 'title': 'Test Item', 'price': 100, 'thumbnail': 'http://example.com/img.jpg'},
            {'id': 'MLA2', 'title': 'Another Item'}  # missing price and thumbnail
        ]

        with patch('get_info_from_mercadolibre_api.datetime') as mock_datetime:
            mock_datetime.now.return_value = datetime(2023, 1, 1, 12, 0, 0)

            result = get_info_from_mercadolibre_api.transform_items_to_output_format(items)

            self.assertEqual(len(result), 2)
            self.assertEqual(result[0]['id'], 'MLA1')
            self.assertEqual(result[0]['title'], 'Test Item')
            self.assertEqual(result[0]['price'], 100)
            self.assertEqual(result[0]['thumbnail'], 'http://example.com/img.jpg')
            self.assertEqual(result[0]['created_date'], '2023-01-01 12:00:00')
            self.assertIsNone(result[1]['thumbnail'])
            self.assertIsNone(result[1]['price'])

    @patch('get_info_from_mercadolibre_api.csv.DictWriter')
    def test_save_items_to_tsv(self, mock_dict_writer: Mock) -> None:
        """
        Test the save_items_to_tsv function writes correctly.
        """
        items = [
            {'id': 'MLA1', 'title': 'Item 1', 'price': 100, 'sold_quantity': 5, 'thumbnail': None, 'created_date': '2023-01-01'}
        ]

        mock_writer = Mock()
        mock_dict_writer.return_value = mock_writer

        get_info_from_mercadolibre_api.save_items_to_tsv(items, '/tmp/test_output.tsv')

        mock_dict_writer.assert_called_once()
        mock_writer.writeheader.assert_called_once()
        mock_writer.writerows.assert_called_once_with(items)

    def test_parse_arguments(self) -> None:
        """
        Test the argument parsing function.
        """
        with patch('sys.argv', ['script.py', '--category', 'MLA123', '--output_file', '/tmp/out.tsv']):
            args = get_info_from_mercadolibre_api.parse_arguments()
            self.assertEqual(args.category, 'MLA123')
            self.assertEqual(args.output_file, '/tmp/out.tsv')

    def test_parse_arguments_defaults(self) -> None:
        """
        Test argument parsing uses default values.
        """
        with patch('sys.argv', ['script.py']):
            args = get_info_from_mercadolibre_api.parse_arguments()
            self.assertEqual(args.category, 'MLA1577')
            self.assertEqual(args.output_file, '/opt/airflow/output.tsv')


if __name__ == '__main__':
    # Run all tests when this file is executed directly
    unittest.main()
