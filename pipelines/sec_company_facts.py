"""Load SEC Company Facts observations for the fixed equity universe."""

import argparse
from datetime import date

import dlt
from dotenv import load_dotenv

from pipelines.helpers.sec import SEC_DATA_URL, SEC_FILES_URL, get_sec_json, sec_companies_resource


def company_fact_rows(payload: dict, start_date: date, end_date: date):
    for taxonomy, concepts in payload["facts"].items():
        for concept, definition in concepts.items():
            concept_fields = {key: value for key, value in definition.items() if key != "units"}
            for unit, observations in definition["units"].items():
                for observation in observations:
                    filed_date = date.fromisoformat(observation["filed"])
                    if start_date <= filed_date < end_date:
                        yield {
                            "cik": str(payload["cik"]),
                            "entityName": payload["entityName"],
                            "taxonomy": taxonomy,
                            "concept": concept,
                            **concept_fields,
                            "unit": unit,
                            **observation,
                            "val": str(observation["val"]),
                        }


@dlt.transformer(
    name="sec_company_facts",
    write_disposition="append",
    columns={
        "val": {"data_type": "text", "nullable": False},
        "filed": {"data_type": "text", "nullable": False},
        "start": {"data_type": "text", "nullable": True},
        "end": {"data_type": "text", "nullable": False},
    },
)
def sec_company_facts_resource(
    company: dict,
    start_date: date,
    end_date: date,
    data_url: str = SEC_DATA_URL,
):
    requested_cik = str(company["cik"]).zfill(10)
    payload = get_sec_json(
        f"{data_url.rstrip('/')}/api/xbrl/companyfacts/CIK{requested_cik}.json"
    )
    yield from company_fact_rows(payload, start_date, end_date)


@dlt.source(name="sec_company_facts")
def sec_company_facts_source(
    start_date: date,
    end_date: date,
    data_url: str = SEC_DATA_URL,
    files_url: str = SEC_FILES_URL,
):
    if start_date >= end_date:
        raise ValueError("start date must be before end date")

    companies = sec_companies_resource(files_url)
    return companies | sec_company_facts_resource(start_date, end_date, data_url)


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("start_date", type=date.fromisoformat)
    parser.add_argument("end_date", type=date.fromisoformat)
    parser.add_argument("--destination", required=True)
    args = parser.parse_args()

    pipeline = dlt.pipeline(
        pipeline_name="sec_company_facts",
        pipelines_dir=".dlt/state/dev/pipelines",
        destination=dlt.destinations.filesystem(bucket_url=args.destination),
        dataset_name="raw",
    )
    print(
        pipeline.run(
            sec_company_facts_source(args.start_date, args.end_date),
            loader_file_format="parquet",
        )
    )


if __name__ == "__main__":
    main()
