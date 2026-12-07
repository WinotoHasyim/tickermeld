"""Shared Alpaca historical-bars source."""

import os
from datetime import date, datetime

from dlt.destinations.adapters import bigquery_adapter
from dlt.sources.rest_api import rest_api_source

from pipelines.helpers.partition import add_partition_date, partition_source
from pipelines.helpers.time import format_alpaca_interval
from pipelines.settings import SYMBOLS

ALPACA_DATA_URL = "https://data.alpaca.markets/"


def flatten_bars(response: dict):
    currency = response.get("currency")
    for symbol, bars in response["bars"].items():
        for bar in bars:
            row = {
                "symbol": symbol,
                **bar,
                "event_date": date.fromisoformat(bar["t"][:10]),
            }
            if currency is not None:
                row["currency"] = currency
            yield row


def bars_source(
    *,
    resource_name: str,
    timeframe: str,
    start_at: datetime,
    end_at: datetime,
    base_url: str = ALPACA_DATA_URL,
):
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
                    "name": resource_name,
                    "write_disposition": "append",
                    "columns": {
                        "event_date": {
                            "data_type": "date",
                            "nullable": False,
                            "partition": True,
                        },
                        "t": {"data_type": "text", "nullable": False},
                        "o": {"data_type": "double", "nullable": False},
                        "h": {"data_type": "double", "nullable": False},
                        "l": {"data_type": "double", "nullable": False},
                        "c": {"data_type": "double", "nullable": False},
                        "vw": {"data_type": "double", "nullable": False},
                    },
                    "processing_steps": [
                        {"yield_map": flatten_bars},
                        {
                            "map": lambda bar: add_partition_date(
                                bar, "event_date", bar["event_date"]
                            )
                        },
                    ],
                    "endpoint": {
                        "path": "v2/stocks/bars",
                        "data_selector": "$",
                        "params": {
                            "symbols": ",".join(SYMBOLS),
                            "timeframe": timeframe,
                            "start": start,
                            "end": end,
                            "limit": 10_000,
                            "adjustment": "raw",
                            "feed": "iex",
                            "sort": "asc",
                        },
                    },
                }
            ],
        },
        name=f"alpaca_{resource_name}",
    )
    bigquery_adapter(source.resources[resource_name], cluster="symbol")
    return partition_source(source, "event_date")
