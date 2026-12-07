"""Load Alpaca corporate actions for the fixed equity universe."""

import argparse
import os
from datetime import date, timedelta

from dlt.destinations.adapters import bigquery_adapter
from dlt.sources.rest_api import rest_api_source
from dotenv import load_dotenv

from pipelines.helpers.dlt_pipeline import raw_pipeline
from pipelines.helpers.partition import add_partition_date, partition_source
from pipelines.settings import SYMBOLS

ALPACA_DATA_URL = "https://data.alpaca.markets/"

ACTION_GROUPS = {
    "capital_gains_distributions": "capital_gains_distribution",
    "cash_dividends": "cash_dividend",
    "cash_mergers": "cash_merger",
    "forward_splits": "forward_split",
    "name_changes": "name_change",
    "partial_calls": "partial_call",
    "redemptions": "redemption",
    "reorganizations": "reorganization",
    "reverse_splits": "reverse_split",
    "rights_distributions": "rights_distribution",
    "spin_offs": "spin_off",
    "stock_and_cash_mergers": "stock_and_cash_merger",
    "stock_dividends": "stock_dividend",
    "stock_mergers": "stock_merger",
    "unit_splits": "unit_split",
    "worthless_removals": "worthless_removal",
}
DOUBLE_FIELDS = {
    "acquiree_rate",
    "acquirer_rate",
    "alternate_rate",
    "cash_rate",
    "dividend_rate",
    "long_term_rate",
    "new_rate",
    "old_rate",
    "price",
    "rate",
    "short_term_rate",
    "source_rate",
}


def corporate_action_table(action: dict) -> str:
    return f"corporate_actions_{action['action_type']}"


def normalize_doubles(value):
    if isinstance(value, dict):
        return {
            key: float(child)
            if key in DOUBLE_FIELDS and child is not None
            else normalize_doubles(child)
            for key, child in value.items()
        }
    if isinstance(value, list):
        return [normalize_doubles(child) for child in value]
    return value


def flatten_corporate_actions(response: dict):
    for group, actions in response["corporate_actions"].items():
        action_type = ACTION_GROUPS[group]
        for action in actions:
            yield {"action_type": action_type, **normalize_doubles(action)}


def corporate_actions_source(start_date: date, end_date: date, base_url: str):
    if start_date >= end_date:
        raise ValueError("start date must be before end date")

    start = start_date.isoformat()
    end = (end_date - timedelta(days=1)).isoformat()

    source = rest_api_source(
        {
            "client": {
                "base_url": base_url,
                "headers": {
                    "APCA-API-KEY-ID": os.environ["APCA_API_KEY_ID"],
                    "APCA-API-SECRET-KEY": os.environ["APCA_API_SECRET_KEY"],
                },
                "paginator": {
                    "type": "cursor",
                    "cursor_path": "next_page_token",
                    "cursor_param": "page_token",
                },
            },
            "resources": [
                {
                    "name": "corporate_actions",
                    "table_name": corporate_action_table,
                    "write_disposition": "append",
                    "columns": {
                        "process_date": {
                            "data_type": "date",
                            "nullable": False,
                            "partition": True,
                        }
                    },
                    "processing_steps": [
                        {"yield_map": flatten_corporate_actions},
                        {
                            "map": lambda action: add_partition_date(
                                action,
                                "process_date",
                                date.fromisoformat(action["process_date"]),
                            )
                        },
                    ],
                    "endpoint": {
                        "path": "v1/corporate-actions",
                        "data_selector": "$",
                        "params": {
                            "symbols": ",".join(SYMBOLS),
                            "start": start,
                            "end": end,
                            "region": "us",
                            "limit": 1000,
                            "data_quality": "all",
                            "sort": "asc",
                        },
                    },
                }
            ],
        },
        name="alpaca_corporate_actions",
    )
    bigquery_adapter(source.resources["corporate_actions"], cluster="id")
    return partition_source(source, "process_date")


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("start_date", type=date.fromisoformat)
    parser.add_argument("end_date", type=date.fromisoformat)
    args = parser.parse_args()

    pipeline = raw_pipeline("alpaca_corporate_actions")
    print(
        pipeline.run(
            corporate_actions_source(args.start_date, args.end_date, ALPACA_DATA_URL),
            loader_file_format="parquet",
        )
    )


if __name__ == "__main__":
    main()
