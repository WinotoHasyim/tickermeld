"""Load Alpaca corporate actions for the fixed equity universe."""

import argparse
import os
from datetime import date, timedelta

import dlt
from dlt.sources.rest_api import rest_api_source
from dotenv import load_dotenv

from pipelines.settings import SYMBOLS

ALPACA_DATA_URL = "https://data.alpaca.markets/"


def flatten_corporate_actions(response: dict):
    for group, actions in response["corporate_actions"].items():
        action_type = group.removesuffix("s")
        for action in actions:
            yield {"action_type": action_type, **action}


def corporate_actions_source(start_date: date, end_date: date, base_url: str):
    if start_date >= end_date:
        raise ValueError("start date must be before end date")

    start = start_date.isoformat()
    end = (end_date - timedelta(days=1)).isoformat()

    return rest_api_source(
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
                    "write_disposition": "append",
                    "processing_steps": [{"yield_map": flatten_corporate_actions}],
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


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("start_date", type=date.fromisoformat)
    parser.add_argument("end_date", type=date.fromisoformat)
    parser.add_argument("--destination", required=True)
    args = parser.parse_args()

    pipeline = dlt.pipeline(
        pipeline_name="alpaca_corporate_actions",
        pipelines_dir=".dlt/state/dev/pipelines",
        destination=dlt.destinations.filesystem(bucket_url=args.destination),
        dataset_name="raw",
    )
    print(
        pipeline.run(
            corporate_actions_source(args.start_date, args.end_date, ALPACA_DATA_URL),
            loader_file_format="parquet",
        )
    )


if __name__ == "__main__":
    main()
