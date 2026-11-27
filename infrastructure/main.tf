provider "google" {
  project = var.project_id
}

locals {
  required_services = toset([
    "bigquery.googleapis.com",
    "storage.googleapis.com",
  ])

  datasets = {
    raw = {
      dataset_id    = "equity_raw"
      friendly_name = "Equity Raw"
      description   = "Source-conformed tables backed by the development data lake."
    }
    staging = {
      dataset_id    = "equity_staging"
      friendly_name = "Equity Staging"
      description   = "Cleaned, renamed, and typed dbt models used to build analytical models."
    }
    analytics = {
      dataset_id    = "equity_analytics"
      friendly_name = "Equity Analytics"
      description   = "Business-facing dimensions, facts, and analytical marts."
    }
  }

  labels = {
    application = "equity-data-platform"
    environment = "dev"
    managed_by  = "terraform"
  }
}

resource "google_project_service" "required" {
  for_each = local.required_services

  project            = var.project_id
  service            = each.value
  disable_on_destroy = false
}

resource "google_storage_bucket" "raw" {
  name                        = var.raw_bucket_name
  project                     = var.project_id
  location                    = var.location
  storage_class               = "STANDARD"
  force_destroy               = false
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  labels                      = local.labels

  depends_on = [google_project_service.required]
}

resource "google_bigquery_dataset" "datasets" {
  for_each = local.datasets

  project                    = var.project_id
  dataset_id                 = each.value.dataset_id
  friendly_name              = each.value.friendly_name
  description                = each.value.description
  location                   = var.location
  delete_contents_on_destroy = false
  labels                     = local.labels

  depends_on = [google_project_service.required]
}
