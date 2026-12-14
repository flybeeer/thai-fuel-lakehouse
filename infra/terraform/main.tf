locals {
  bucket_name = "${var.project_id}-data"
}

resource "google_project_service" "apis" {
  for_each = toset([
    "storage.googleapis.com",
    "iam.googleapis.com",
    # Needed to mint tokens when impersonating the pipeline service account (no keys).
    "iamcredentials.googleapis.com",
    # Security Token Service: swaps GitHub's OIDC token for a Google token (github_actions.tf).
    "sts.googleapis.com",
  ])

  service            = each.value
  disable_on_destroy = false
}

# One bucket, one prefix per medallion layer.
resource "google_storage_bucket" "lakehouse" {
  name                        = local.bucket_name
  location                    = upper(var.region)
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false

  # Versioning stays off: Iceberg keeps its own snapshots, and old object versions would count
  # against the free storage quota.
  versioning {
    enabled = false
  }

  # Soft delete would keep every file Iceberg replaces for 7 days and bill it as storage;
  # Iceberg snapshots already give us recovery, so turn it off to stay inside the free quota.
  soft_delete_policy {
    retention_duration_seconds = 0
  }

  lifecycle_rule {
    condition {
      age = 1
    }
    action {
      type = "AbortIncompleteMultipartUpload"
    }
  }

  labels = {
    project = "thai-fuel-lakehouse"
  }

  depends_on = [google_project_service.apis]
}

# GCS has no real folders; a placeholder object makes each layer visible in the console.
resource "google_storage_bucket_object" "layer_prefix" {
  for_each = toset(var.layers)

  bucket  = google_storage_bucket.lakehouse.name
  name    = "${each.value}/.keep"
  content = "Medallion layer: ${each.value}"
}

# Identity for pipelines (dlt, dbt, consumer). No key is created here: run locally with
# `gcloud auth application-default login --impersonate-service-account`, and use workload
# identity federation from GitHub Actions later.
resource "google_service_account" "pipeline" {
  account_id   = "lakehouse-pipeline"
  display_name = "Lakehouse pipeline (dlt, dbt, consumer)"

  depends_on = [google_project_service.apis]
}

# Least privilege: object read/write on this bucket only, nothing project-wide.
resource "google_storage_bucket_iam_member" "pipeline_objects" {
  bucket = google_storage_bucket.lakehouse.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.pipeline.email}"
}
