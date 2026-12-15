variable "project_id" {
  description = "GCP project that holds the lakehouse."
  type        = string
  default     = "thai-fuel-lakehouse"
}

variable "region" {
  description = "Region for the bucket. us-central1, us-east1 and us-west1 are covered by the Cloud Storage Always Free tier."
  type        = string
  default     = "us-central1"

  validation {
    condition     = contains(["us-central1", "us-east1", "us-west1"], var.region)
    error_message = "Use a US region covered by the Always Free tier to keep costs at zero."
  }
}

variable "layers" {
  description = "Medallion layers, created as top-level prefixes in the bucket."
  type        = list(string)
  default     = ["bronze", "silver", "gold"]
}

variable "github_repository" {
  description = "owner/name of the GitHub repository whose workflows run the pipelines."
  type        = string
  default     = "flybeeer/thai-fuel-lakehouse"
}

variable "github_repository_id" {
  description = "Numeric id of that repository (gh api repos/OWNER/NAME --jq .id)."
  type        = string
  default     = "1492367673"
}

variable "enable_ais_bridge" {
  description = "Create the AIS bridge VM and what it needs (ADR-009)."
  type        = bool
  default     = false
}

variable "kafka_bootstrap_servers" {
  description = "host:port of the Kafka service. Only used by the AIS bridge."
  type        = string
  default     = ""
}

variable "schema_registry_url" {
  description = "Karapace URL, https://host:port, without credentials. Only used by the AIS bridge."
  type        = string
  default     = ""
}

variable "schema_registry_user" {
  description = "Schema registry user. Its password goes into Secret Manager by hand."
  type        = string
  default     = "avnadmin"
}
