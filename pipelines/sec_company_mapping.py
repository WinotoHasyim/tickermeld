"""Load SEC company identifiers for the fixed equity universe."""

import argparse
import os

import dlt
from dlt.sources.rest_api import rest_api_source
from dotenv import load_dotenv

from pipelines.settings import SYMBOLS

SEC_FILES_URL = "https://www.sec.gov/"


def flatten_companies(response: dict):
    fields = response["fields"]
    for values in response["data"]:
        company = dict(zip(fields, values, strict=True))
        if company["ticker"] in SYMBOLS:
            yield company


def sec_company_mapping_source(base_url: str):
    return rest_api_source(
        {
            "client": {
                "base_url": base_url,
                "headers": {
                    "User-Agent": os.environ["SEC_USER_AGENT"],
                    "Accept-Encoding": "gzip, deflate",
                },
            },
            "resources": [
                {
                    "name": "sec_company_mapping",
                    "write_disposition": "append",
                    "processing_steps": [{"yield_map": flatten_companies}],
                    "endpoint": {
                        "path": "files/company_tickers_exchange.json",
                        "paginator": "single_page",
                        "data_selector": "$",
                    },
                }
            ],
        },
        name="sec_company_mapping",
    )


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("--destination", required=True)
    args = parser.parse_args()

    pipeline = dlt.pipeline(
        pipeline_name="sec_company_mapping",
        pipelines_dir=".dlt/state/dev/pipelines",
        destination=dlt.destinations.filesystem(bucket_url=args.destination),
        dataset_name="raw",
    )
    print(
        pipeline.run(
            sec_company_mapping_source(SEC_FILES_URL),
            loader_file_format="parquet",
        )
    )


if __name__ == "__main__":
    main()
