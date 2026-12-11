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
