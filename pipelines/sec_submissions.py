"""Load SEC filing submissions for the fixed equity universe."""

import argparse
from datetime import UTC, date, datetime
from typing import Literal

import dlt
from dlt.destinations.adapters import bigquery_adapter
from dotenv import load_dotenv

from pipelines.helpers.dlt_pipeline import raw_pipeline
from pipelines.helpers.partition import add_partition_date, partition_source
from pipelines.helpers.sec import (
    SEC_DATA_URL,
    SEC_FILES_URL,
    get_sec_json,
    sec_companies_resource,
)
from pipelines.helpers.time import parse_timestamp

SUBMISSION_HINTS = dlt.mark.make_hints(
    table_name="sec_submissions",
    columns={
        "filingDate": {
            "data_type": "date",
            "nullable": False,
            "partition": True,
        },
        "reportDate": {"data_type": "text"},
        "acceptanceDateTime": {"data_type": "text"},
    },
)
ENTITY_HINTS = dlt.mark.make_hints(
    table_name="sec_submission_entities",
    columns={
        "lei": {"data_type": "text"},
        "addresses__business__country": {"data_type": "text"},
        "addresses__business__country_code": {"data_type": "text"},
        "addresses__business__foreign_state_territory": {"data_type": "text"},
        "addresses__business__is_foreign_location": {"data_type": "bigint"},
        "addresses__business__street2": {"data_type": "text"},
        "addresses__mailing__country": {"data_type": "text"},
        "addresses__mailing__country_code": {"data_type": "text"},
        "addresses__mailing__foreign_state_territory": {"data_type": "text"},
        "addresses__mailing__street2": {"data_type": "text"},
        "ingestion_date": {
            "data_type": "date",
            "nullable": False,
            "partition": True,
        },
    },
    nested_hints={
        "formerNames": dlt.mark.make_nested_hints(
            columns={
                "from": {"data_type": "text"},
                "to": {"data_type": "text"},
            }
        ),
        "filing_files": dlt.mark.make_nested_hints(
            columns={
                "filingFrom": {"data_type": "text"},
                "filingTo": {"data_type": "text"},
            }
        ),
    },
)


def filing_rows(
    columns: dict[str, list],
    cik: str,
    source_file: str,
):
    fields = list(columns)
    for values in zip(*(columns[field] for field in fields), strict=True):
        filing = {
            "cik": cik,
            "_source_file": source_file,
            **dict(zip(fields, values, strict=True)),
        }
        filing["filingDate"] = date.fromisoformat(filing["filingDate"])
        yield filing


def filing_in_range(filing: dict, start_date: date, end_date: date) -> bool:
    filing_date = filing["filingDate"]
    return start_date <= filing_date < end_date


def archive_overlaps(descriptor: dict, start_date: date, end_date: date) -> bool:
    archive_start = date.fromisoformat(descriptor["filingFrom"])
    archive_end = date.fromisoformat(descriptor["filingTo"])
    return archive_start < end_date and archive_end >= start_date


def filing_accepted_in_range(filing: dict, start_at: datetime, end_at: datetime) -> bool:
    accepted_at = datetime.fromisoformat(filing["acceptanceDateTime"]).astimezone(UTC)
    return start_at <= accepted_at < end_at


@dlt.transformer(name="sec_submissions", write_disposition="append")
def sec_submissions_resource(
    company: dict,
    mode: Literal["backfill", "incremental"],
    start: date | datetime,
    end: date | datetime,
    ingestion_date: date,
    data_url: str = SEC_DATA_URL,
):
    requested_cik = str(company["cik"]).zfill(10)
    source_file = f"CIK{requested_cik}.json"
    payload = get_sec_json(f"{data_url.rstrip('/')}/submissions/{source_file}")
    cik = payload["cik"]

    if mode == "backfill":
        entity = {key: value for key, value in payload.items() if key != "filings"}
        entity["filing_files"] = payload["filings"]["files"]
        add_partition_date(entity, "ingestion_date", ingestion_date)
        yield dlt.mark.with_hints(entity, ENTITY_HINTS, create_table_variant=True)

    seen_accessions = set()

    for filing in filing_rows(payload["filings"]["recent"], cik, source_file):
        accession_number = filing["accessionNumber"]
        seen_accessions.add(accession_number)

        if mode == "incremental":
            should_emit = filing_accepted_in_range(filing, start, end)
        else:
            should_emit = filing_in_range(filing, start, end)

        if should_emit:
            yield dlt.mark.with_hints(filing, SUBMISSION_HINTS)

    if mode == "incremental":
        return

    for historical_file in payload["filings"]["files"]:
        if not archive_overlaps(historical_file, start, end):
            continue
        name = historical_file["name"]
        payload = get_sec_json(f"{data_url.rstrip('/')}/submissions/{name}")
        for filing in filing_rows(payload, cik, name):
            accession_number = filing["accessionNumber"]
            if accession_number in seen_accessions or not filing_in_range(filing, start, end):
                continue
            seen_accessions.add(accession_number)
            yield dlt.mark.with_hints(filing, SUBMISSION_HINTS)


@dlt.source(name="sec_submissions")
def _sec_submissions_source(
    mode: Literal["backfill", "incremental"],
    start: date | datetime,
    end: date | datetime,
    data_url: str = SEC_DATA_URL,
    files_url: str = SEC_FILES_URL,
):
    if mode == "backfill" and (type(start) is not date or type(end) is not date):
        raise TypeError("backfill requires dates")
    if mode == "incremental" and not (isinstance(start, datetime) and isinstance(end, datetime)):
        raise TypeError("incremental requires timestamps")
    if start >= end:
        raise ValueError("start must be before end")

    companies = sec_companies_resource(files_url)
    return companies | sec_submissions_resource(
        mode,
        start,
        end,
        datetime.now(UTC).date(),
        data_url,
    )


def sec_submissions_source(
    mode: Literal["backfill", "incremental"],
    start: date | datetime,
    end: date | datetime,
    data_url: str = SEC_DATA_URL,
    files_url: str = SEC_FILES_URL,
):
    source = _sec_submissions_source(mode, start, end, data_url, files_url)
    bigquery_adapter(source.resources["sec_submissions"], cluster="cik")
    return partition_source(source, "filing_date", "ingestion_date")


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="mode", required=True)

    backfill = commands.add_parser("backfill")
    backfill.add_argument("start", type=date.fromisoformat)
    backfill.add_argument("end", type=date.fromisoformat)

    incremental = commands.add_parser("incremental")
    incremental.add_argument("start", type=parse_timestamp)
    incremental.add_argument("end", type=parse_timestamp)
    args = parser.parse_args()

    pipeline = raw_pipeline("sec_submissions")
    print(
        pipeline.run(
            sec_submissions_source(args.mode, args.start, args.end),
            loader_file_format="parquet",
        )
    )


if __name__ == "__main__":
    main()
