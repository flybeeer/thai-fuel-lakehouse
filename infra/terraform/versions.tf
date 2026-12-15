terraform {
  required_version = ">= 1.6"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
    # Zips the AIS bridge's code.
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.4"
    }
  }

  # Local state for now. Move to a GCS backend once more than one machine applies changes.
}

provider "google" {
  project = var.project_id
  region  = var.region
}
