"""Load Alpaca asset snapshots for the fixed equity universe."""

import argparse
import os

import dlt
from dlt.sources.rest_api import rest_api_source
from dotenv import load_dotenv

from pipelines.helpers.dlt_pipeline import raw_pipeline
from pipelines.settings import SYMBOLS

ALPACA_TRADING_URL = "https://paper-api.alpaca.markets/"


@dlt.resource(name="asset_symbols", selected=False)
def asset_symbols():
    yield [{"symbol": symbol} for symbol in SYMBOLS]


def assets_source(base_url: str):
    return rest_api_source(
        {
            "client": {
                "base_url": base_url,
                "headers": {
                    "APCA-API-KEY-ID": os.environ["APCA_API_KEY_ID"],
                    "APCA-API-SECRET-KEY": os.environ["APCA_API_SECRET_KEY"],
                },
            },
            "resources": [
                asset_symbols(),
                {
                    "name": "assets",
                    "write_disposition": "append",
                    "endpoint": {
                        "path": "v2/assets/{symbol_or_asset_id}",
                        "paginator": "single_page",
                        "data_selector": "$",
                        "params": {
                            "symbol_or_asset_id": {
                                "type": "resolve",
                                "resource": "asset_symbols",
                                "field": "symbol",
                            }
                        },
                    },
                },
            ],
        },
        name="alpaca_assets",
    )


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.parse_args()

    pipeline = raw_pipeline("alpaca_assets")
    print(
        pipeline.run(
            assets_source(ALPACA_TRADING_URL),
            loader_file_format="parquet",
        )
    )


if __name__ == "__main__":
    main()
