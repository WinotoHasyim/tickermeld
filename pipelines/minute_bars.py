"""Load Alpaca minute bars for the fixed equity universe."""

import argparse
from datetime import UTC, datetime

import dlt
from dotenv import load_dotenv

from pipelines.alpaca_bars import ALPACA_DATA_URL, bars_source


def parse_timestamp(value: str) -> datetime:
    timestamp = datetime.fromisoformat(value)
    if timestamp.tzinfo is None:
        raise argparse.ArgumentTypeError("timestamp must include a timezone")
    return timestamp.astimezone(UTC)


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
    parser.add_argument("--destination", required=True)
    args = parser.parse_args()

    pipeline = dlt.pipeline(
        pipeline_name="alpaca_minute_bars",
        pipelines_dir=".dlt/state/dev/pipelines",
        destination=dlt.destinations.filesystem(bucket_url=args.destination),
        dataset_name="raw",
    )
    print(
        pipeline.run(
            minute_bars_source(args.start_at, args.end_at, ALPACA_DATA_URL),
            loader_file_format="parquet",
        )
    )


if __name__ == "__main__":
    main()
