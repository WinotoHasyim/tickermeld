output "bigquery_datasets" {
  description = "BigQuery datasets keyed by logical layer."
  value = {
    for layer, dataset in google_bigquery_dataset.datasets : layer => dataset.dataset_id
  }
}

output "raw_bucket_url" {
  description = "GCS destination for dlt pipelines."
  value       = google_storage_bucket.raw.url
}
