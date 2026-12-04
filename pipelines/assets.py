"""Load Alpaca asset snapshots for the fixed equity universe."""

import argparse
import os

import dlt
from dlt.sources.rest_api import rest_api_source
from dotenv import load_dotenv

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
    parser.add_argument("--raw-bucket", required=True)
    args = parser.parse_args()

    pipeline = dlt.pipeline(
        pipeline_name="alpaca_assets",
        pipelines_dir=".dlt/state/dev/pipelines",
        destination=dlt.destinations.bigquery(
            project_id=os.environ["GCP_PROJECT_ID"],
            location=os.environ["GCP_LOCATION"],
            truncate_tables_on_staging_destination_before_load=False,
        ),
        staging=dlt.destinations.filesystem(bucket_url=args.raw_bucket),
        dataset_name="raw",
    )
    print(
        pipeline.run(
            assets_source(ALPACA_TRADING_URL),
            loader_file_format="parquet",
        )
    )


if __name__ == "__main__":
    main()
