"""Load Alpaca news for the fixed equity universe."""

import argparse
import os
from datetime import UTC, datetime

from dlt.sources.rest_api import rest_api_source
from dotenv import load_dotenv

from pipelines.helpers.dlt_pipeline import raw_pipeline
from pipelines.helpers.partition import add_partition_date, partition_source
from pipelines.helpers.time import format_alpaca_interval, parse_timestamp
from pipelines.settings import SYMBOLS

ALPACA_DATA_URL = "https://data.alpaca.markets/v1beta1/"


def news_source(start_at: datetime, end_at: datetime, base_url: str):
    start, end = format_alpaca_interval(start_at, end_at)
    ingestion_date = datetime.now(UTC).date()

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
                    "name": "news",
                    "write_disposition": "append",
                    "columns": {
                        "ingestion_date": {
                            "data_type": "date",
                            "nullable": False,
                            "partition": True,
                        },
                        "created_at": {"data_type": "text", "nullable": False},
                        "updated_at": {"data_type": "text", "nullable": False},
                    },
                    "processing_steps": [
                        {
                            "map": lambda article: add_partition_date(
                                article, "ingestion_date", ingestion_date
                            )
                        }
                    ],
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
    return partition_source(source, "ingestion_date")


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("start_at", type=parse_timestamp)
    parser.add_argument("end_at", type=parse_timestamp)
    args = parser.parse_args()

    pipeline = raw_pipeline("alpaca_news")
    print(
        pipeline.run(
            news_source(args.start_at, args.end_at, ALPACA_DATA_URL),
            loader_file_format="parquet",
        )
    )


if __name__ == "__main__":
    main()
