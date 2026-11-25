"""Load Alpaca daily bars for the fixed equity universe."""

import argparse
from datetime import UTC, date, datetime, time

import dlt
from dotenv import load_dotenv

from pipelines.alpaca_bars import ALPACA_DATA_URL, bars_source


def daily_bars_source(start_date: date, end_date: date, base_url: str):
    if start_date >= end_date:
        raise ValueError("start date must be before end date")
    return bars_source(
        resource_name="daily_bars",
        timeframe="1Day",
        start_at=datetime.combine(start_date, time.min, tzinfo=UTC),
        end_at=datetime.combine(end_date, time.min, tzinfo=UTC),
        base_url=base_url,
    )


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("start_date", type=date.fromisoformat)
    parser.add_argument("end_date", type=date.fromisoformat)
    parser.add_argument("--destination", required=True)
    args = parser.parse_args()

    pipeline = dlt.pipeline(
        pipeline_name="alpaca_daily_bars",
        pipelines_dir=".dlt/state/dev/pipelines",
        destination=dlt.destinations.filesystem(bucket_url=args.destination),
        dataset_name="raw",
    )
    print(
        pipeline.run(
            daily_bars_source(args.start_date, args.end_date, ALPACA_DATA_URL),
            loader_file_format="parquet",
        )
    )


if __name__ == "__main__":
    main()
