"""Load Alpaca quotes for the fixed equity universe."""

import argparse
import os
from datetime import date, datetime

from dlt.destinations.adapters import bigquery_adapter
from dlt.sources.rest_api import rest_api_source
from dotenv import load_dotenv

from pipelines.helpers.dlt_pipeline import raw_pipeline
from pipelines.helpers.partition import add_partition_date, partition_source
from pipelines.helpers.time import format_alpaca_interval, parse_timestamp
from pipelines.settings import SYMBOLS

ALPACA_DATA_URL = "https://data.alpaca.markets/"


def flatten_quotes(response: dict):
    currency = response.get("currency")
    for symbol, quotes in response["quotes"].items():
        for quote in quotes:
            row = {
                "symbol": symbol,
                **quote,
                "event_date": date.fromisoformat(quote["t"][:10]),
            }
            if currency is not None:
                row["currency"] = currency
            yield row


def quotes_source(start_at: datetime, end_at: datetime, base_url: str):
    start, end = format_alpaca_interval(start_at, end_at)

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
                    "name": "quotes",
                    "write_disposition": "append",
                    "columns": {
                        "event_date": {
                            "data_type": "date",
                            "nullable": False,
                            "partition": True,
                        },
                        "t": {"data_type": "text", "nullable": False},
                        "ap": {"data_type": "double", "nullable": False},
                        "bp": {"data_type": "double", "nullable": False},
                    },
                    "processing_steps": [
                        {"yield_map": flatten_quotes},
                        {
                            "map": lambda quote: add_partition_date(
                                quote, "event_date", quote["event_date"]
                            )
                        },
                    ],
                    "endpoint": {
                        "path": "v2/stocks/quotes",
                        "data_selector": "$",
                        "params": {
                            "symbols": ",".join(SYMBOLS),
                            "start": start,
                            "end": end,
                            "limit": 10_000,
                            "feed": "iex",
                            "sort": "asc",
                        },
                    },
                }
            ],
        },
        name="alpaca_quotes",
    )
    bigquery_adapter(source.resources["quotes"], cluster="symbol")
    return partition_source(source, "event_date")


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("start_at", type=parse_timestamp)
    parser.add_argument("end_at", type=parse_timestamp)
    args = parser.parse_args()

    pipeline = raw_pipeline("alpaca_quotes")
    print(
        pipeline.run(
            quotes_source(args.start_at, args.end_at, ALPACA_DATA_URL),
            loader_file_format="parquet",
        )
    )


if __name__ == "__main__":
    main()
