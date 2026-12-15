locals {
  name      = "ais-bridge"
  repo_root = "${path.module}/../../.."
  # Only what the bridge imports, plus the lock file that pins its dependencies.
  code_files = [
    "pyproject.toml",
    "uv.lock",
    ".python-version",
    "README.md",
    "dbt/seeds/oil_terminals.csv",
    "streaming/__init__.py",
    "streaming/ais.py",
    "streaming/ais_bridge.py",
    "streaming/config.py",
    "streaming/events.py",
    "streaming/schemas/ais_tanker_position.avsc",
  ]
  secrets = toset(["kafka-ssl-ca", "kafka-ssl-cert", "kafka-ssl-key", "schema-registry-password"])
}

resource "google_project_service" "apis" {
  for_each = toset([
    "compute.googleapis.com",
    "iap.googleapis.com",
    "secretmanager.googleapis.com",
  ])

  service            = each.value
  disable_on_destroy = false
}

resource "google_service_account" "bridge" {
  account_id   = local.name
  display_name = "AIS bridge VM"
}

# --- Code: a zip in the bucket, named by its hash so a change is a new object ---

data "archive_file" "code" {
  type        = "zip"
  output_path = "${path.root}/.terraform/ais-bridge.zip"

  dynamic "source" {
    for_each = local.code_files
    content {
      filename = source.value
      content  = file("${local.repo_root}/${source.value}")
    }
  }
}

resource "google_storage_bucket_object" "code" {
  bucket = var.bucket
  name   = "deploy/${local.name}/${data.archive_file.code.output_sha256}.zip"
  source = data.archive_file.code.output_path
}

# The VM reads its code and nothing else in the lakehouse.
resource "google_storage_bucket_iam_member" "bridge_code" {
  bucket = var.bucket
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.bridge.email}"

  condition {
    title      = "ais-bridge-code-only"
    expression = "resource.name.startsWith(\"projects/_/buckets/${var.bucket}/objects/deploy/${local.name}/\")"
  }
}

# --- Secrets: empty containers; values are added by hand so they never enter the state ---

resource "google_secret_manager_secret" "bridge" {
  for_each = local.secrets

  secret_id = "${local.name}-${each.value}"
  replication {
    auto {}
  }

  depends_on = [google_project_service.apis]
}

resource "google_secret_manager_secret_iam_member" "bridge" {
  for_each = google_secret_manager_secret.bridge

  secret_id = each.value.id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.bridge.email}"
}

# --- Network: own VPC, no inbound traffic except SSH through Google's IAP proxy ---

resource "google_compute_network" "bridge" {
  name                    = local.name
  auto_create_subnetworks = false

  depends_on = [google_project_service.apis]
}

resource "google_compute_subnetwork" "bridge" {
  name          = local.name
  network       = google_compute_network.bridge.id
  region        = var.region
  ip_cidr_range = "10.10.0.0/28"
}

resource "google_compute_firewall" "iap_ssh" {
  name          = "${local.name}-iap-ssh"
  network       = google_compute_network.bridge.id
  source_ranges = ["35.235.240.0/20"]

  allow {
    protocol = "tcp"
    ports    = ["22"]
  }
}

# --- VM: the Always Free shape (one e2-micro, 30 GB standard disk) ---

resource "google_compute_instance" "bridge" {
  name                      = local.name
  zone                      = "${var.region}-b"
  machine_type              = "e2-micro"
  allow_stopping_for_update = true

  boot_disk {
    initialize_params {
      image = "debian-cloud/debian-12"
      size  = 30
      type  = "pd-standard"
    }
  }

  network_interface {
    subnetwork = google_compute_subnetwork.bridge.id
    # An ephemeral external IPv4: both Kystverket and Aiven are on the public internet, and
    # Cloud NAT would cost more. See ADR-009 for its price.
    access_config {
      network_tier = "PREMIUM" # the free outbound allowance is for this tier
    }
  }

  service_account {
    email  = google_service_account.bridge.email
    scopes = ["cloud-platform"] # IAM above is what limits it
  }

  shielded_instance_config {
    enable_secure_boot = true
  }

  metadata = {
    enable-oslogin         = "TRUE"
    block-project-ssh-keys = "TRUE"
  }

  # Runs on every boot; a change here replaces the VM, which holds no state.
  metadata_startup_script = templatefile("${path.module}/startup.sh.tftpl", {
    project_id              = var.project_id
    code_url                = "gs://${var.bucket}/${google_storage_bucket_object.code.name}"
    secret_prefix           = local.name
    kafka_bootstrap_servers = var.kafka_bootstrap_servers
    schema_registry_url     = var.schema_registry_url
    schema_registry_user    = var.schema_registry_user
  })

  depends_on = [
    google_storage_bucket_iam_member.bridge_code,
    google_secret_manager_secret_iam_member.bridge,
  ]
}
