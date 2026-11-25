"""Shared Alpaca historical-bars source."""

import os
from datetime import datetime, timedelta

from dlt.sources.rest_api import rest_api_source

from pipelines.settings import SYMBOLS

ALPACA_DATA_URL = "https://data.alpaca.markets/"


def flatten_bars(response: dict):
    currency = response.get("currency")
    for symbol, bars in response["bars"].items():
        for bar in bars:
            row = {"symbol": symbol, **bar}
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
    if start_at.tzinfo is None or end_at.tzinfo is None:
        raise ValueError("start and end timestamps must include a timezone")
    if start_at >= end_at:
        raise ValueError("start timestamp must be before end timestamp")

    start = start_at.isoformat()
    end = (end_at - timedelta(microseconds=1)).isoformat()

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
                    "name": resource_name,
                    "write_disposition": "append",
                    "processing_steps": [{"yield_map": flatten_bars}],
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
