"""Load Alpaca minute bars for the fixed equity universe."""

import argparse
from datetime import datetime

from dotenv import load_dotenv

from pipelines.helpers.alpaca_bars import ALPACA_DATA_URL, bars_source
from pipelines.helpers.dlt_pipeline import raw_pipeline
from pipelines.helpers.time import parse_timestamp


def minute_bars_source(start_at: datetime, end_at: datetime, base_url: str):
    return bars_source(
        resource_name="minute_bars",
        timeframe="1Min",
        start_at=start_at,
        end_at=end_at,
        base_url=base_url,
    )


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("start_at", type=parse_timestamp)
    parser.add_argument("end_at", type=parse_timestamp)
    args = parser.parse_args()

    pipeline = raw_pipeline("alpaca_minute_bars")
    print(
        pipeline.run(
            minute_bars_source(args.start_at, args.end_at, ALPACA_DATA_URL),
            loader_file_format="parquet",
        )
    )


if __name__ == "__main__":
    main()
