output "bucket_name" {
  value = google_storage_bucket.lakehouse.name
}

output "bucket_url" {
  value = google_storage_bucket.lakehouse.url
}

output "pipeline_service_account" {
  value = google_service_account.pipeline.email
}
