variable "location" {
  description = "Shared location for GCS and BigQuery."
  type        = string
}

variable "project_id" {
  description = "Google Cloud project used for local development."
  type        = string
}

variable "raw_bucket_name" {
  description = "Globally unique name for the raw-data bucket."
  type        = string
}
