variable "project_id" {
  type = string
}

variable "region" {
  type = string
}

variable "bucket" {
  description = "Bucket that carries the bridge's code to the VM, under deploy/ais-bridge/."
  type        = string
}

variable "kafka_bootstrap_servers" {
  description = "host:port of the Kafka service."
  type        = string

  validation {
    condition     = can(regex("^[^:/@ ]+:[0-9]+$", var.kafka_bootstrap_servers))
    error_message = "Set kafka_bootstrap_servers to host:port, without a scheme or credentials."
  }
}

variable "schema_registry_url" {
  type = string

  validation {
    condition     = can(regex("^https://[^@ ]+$", var.schema_registry_url))
    error_message = "Set schema_registry_url to https://host:port, without user and password."
  }
}

variable "schema_registry_user" {
  type = string
}
