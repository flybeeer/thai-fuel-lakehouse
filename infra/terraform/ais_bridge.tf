# The AIS bridge VM (ADR-009). Off by default: a plain `terraform apply` creates nothing here.
module "ais_bridge" {
  count  = var.enable_ais_bridge ? 1 : 0
  source = "./ais_bridge"

  project_id              = var.project_id
  region                  = var.region
  bucket                  = google_storage_bucket.lakehouse.name
  kafka_bootstrap_servers = var.kafka_bootstrap_servers
  schema_registry_url     = var.schema_registry_url
  schema_registry_user    = var.schema_registry_user

  depends_on = [google_project_service.apis]
}
