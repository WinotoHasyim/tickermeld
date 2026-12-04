"""Shared dlt pipeline configuration for the raw data layer."""

import os

import dlt


def raw_pipeline(name: str):
    return dlt.pipeline(
        pipeline_name=name,
        pipelines_dir=".dlt/state/dev/pipelines",
        destination=dlt.destinations.bigquery(
            project_id=os.environ["GCP_PROJECT_ID"],
            location=os.environ["GCP_LOCATION"],
            truncate_tables_on_staging_destination_before_load=False,
        ),
        staging=dlt.destinations.filesystem(bucket_url=os.environ["GCS_RAW_BUCKET_URL"]),
        dataset_name="raw",
    )
