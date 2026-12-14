output "bucket_name" {
  value = google_storage_bucket.lakehouse.name
}

output "bucket_url" {
  value = google_storage_bucket.lakehouse.url
}

output "pipeline_service_account" {
  value = google_service_account.pipeline.email
}

# Set as the GitHub repository variable GCP_WORKLOAD_IDENTITY_PROVIDER.
output "workload_identity_provider" {
  value = google_iam_workload_identity_pool_provider.github.name
}
