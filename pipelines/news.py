"""Load Alpaca news for the fixed equity universe."""

import argparse
import os
from datetime import date, timedelta

import dlt
from dlt.sources.rest_api import rest_api_source
from dotenv import load_dotenv

from pipelines.settings import SYMBOLS

ALPACA_DATA_URL = "https://data.alpaca.markets/v1beta1/"


def news_source(start_date: date, end_date: date, base_url: str):
    if start_date >= end_date:
        raise ValueError("start date must be before end date")

    start = f"{start_date.isoformat()}T00:00:00Z"
    last_date = end_date - timedelta(days=1)
    end = f"{last_date.isoformat()}T23:59:59.999999999Z"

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
                    "name": "news",
                    "write_disposition": "append",
                    "endpoint": {
                        "path": "news",
                        "data_selector": "news",
                        "params": {
                            "start": start,
                            "end": end,
                            "symbols": ",".join(SYMBOLS),
                            "limit": 50,
                            "include_content": True,
                            "exclude_contentless": False,
                            "sort": "asc",
                        },
                    },
                }
            ],
        },
        name="alpaca_news",
    )


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("start_date", type=date.fromisoformat)
    parser.add_argument("end_date", type=date.fromisoformat)
    parser.add_argument("--destination", required=True)
    args = parser.parse_args()

    pipeline = dlt.pipeline(
        pipeline_name="alpaca_news",
        pipelines_dir=".dlt/state/dev/pipelines",
        destination=dlt.destinations.filesystem(bucket_url=args.destination),
        dataset_name="raw",
    )
    print(
        pipeline.run(
            news_source(args.start_date, args.end_date, ALPACA_DATA_URL),
            loader_file_format="parquet",
        )
    )


if __name__ == "__main__":
    main()
