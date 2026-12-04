"""Add a date partition column to root and nested dlt rows."""

from datetime import date


def add_partition_date(row: dict, column: str, value: date) -> dict:
    row[column] = value
    _add_to_nested_lists(row, column, value)
    return row


def _add_to_nested_lists(value, column: str, partition_date: date) -> None:
    if isinstance(value, dict):
        for child in value.values():
            _add_to_nested_lists(child, column, partition_date)
    elif isinstance(value, list):
        for index, child in enumerate(value):
            if isinstance(child, dict):
                child[column] = partition_date
                _add_to_nested_lists(child, column, partition_date)
            elif isinstance(child, list):
                _add_to_nested_lists(child, column, partition_date)
            else:
                value[index] = {"value": child, column: partition_date}


def partition_source(source, *columns: str):
    source.schema.merge_hints({"partition": list(columns)})
    return source
