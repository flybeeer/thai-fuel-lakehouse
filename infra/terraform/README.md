# Terraform: GCS lakehouse bucket

Creates, in project `thai-fuel-lakehouse`:

- bucket `thai-fuel-lakehouse-data` in `us-central1` (Always Free region), public access blocked, with `bronze/`, `silver/` and `gold/` prefixes
- service account `lakehouse-pipeline` with `roles/storage.objectUser` on that bucket only
- the Storage, IAM, IAM Credentials and Security Token Service APIs
- workload identity pool `github` with provider `github-oidc`, trusted only for this
  repository's workflows on `main`, allowed to act as `lakehouse-pipeline` (`github_actions.tf`)

No service account key is created.

## Apply

```bash
gcloud auth application-default login
cd infra/terraform
terraform init
terraform plan
terraform apply
```

To change a default, copy `terraform.tfvars.example` to `terraform.tfvars` (git-ignored).

Once ADC impersonates `lakehouse-pipeline` (below), Terraform would run as that service
account, which can only touch bucket objects. Run plan and apply with your own gcloud login
instead, without changing ADC:

```bash
export GOOGLE_OAUTH_ACCESS_TOKEN=$(gcloud auth print-access-token)
terraform -chdir=infra/terraform plan -out tfplan
terraform -chdir=infra/terraform apply tfplan
```

## AIS bridge

`ais_bridge/` holds an e2-micro VM that runs `streaming.ais_bridge` all the time, with its own
network, service account and four secrets (ADR-009). It is off by default.

**Cost:** the VM and disk are Always Free, but Google lists USD 0.005 an hour for the VM's
external IPv4 address, about USD 3.65 a month. Check the first bill.

1. Check that the feed answers: `uv run python -m streaming.ais_bridge --dry-run --seconds 900`.
2. Set `enable_ais_bridge`, `kafka_bootstrap_servers` and `schema_registry_url` in
   `terraform.tfvars`, then init (there is a new provider), plan and apply as above.
3. Add the secret values. They are never in Terraform or its state:

   ```powershell
   gcloud secrets versions add ais-bridge-kafka-ssl-ca --data-file=.kafka/ca.pem
   gcloud secrets versions add ais-bridge-kafka-ssl-cert --data-file=.kafka/service.cert
   gcloud secrets versions add ais-bridge-kafka-ssl-key --data-file=.kafka/service.key
   ```

   Add `ais-bridge-schema-registry-password` in the Console (Security > Secret Manager), so the
   password does not end up in the shell history.
4. Restart the bridge so it reads them, and watch the log:

   ```powershell
   gcloud compute ssh ais-bridge --zone us-central1-b --tunnel-through-iap --command "sudo systemctl restart ais-bridge; sudo journalctl -u ais-bridge -f"
   ```

Adding a new version of a secret leaves the old one active, and six versions are free: disable
or destroy the old ones. A code change takes effect on the next apply, which replaces the VM.

## Run pipelines as the service account

```bash
gcloud iam service-accounts add-iam-policy-binding \
  lakehouse-pipeline@thai-fuel-lakehouse.iam.gserviceaccount.com \
  --member="user:YOUR_EMAIL" --role="roles/iam.serviceAccountTokenCreator"

gcloud auth application-default login \
  --impersonate-service-account=lakehouse-pipeline@thai-fuel-lakehouse.iam.gserviceaccount.com
```

## Cost notes

- The region is validated to `us-central1`, `us-east1` or `us-west1`; other regions are not free.
- Versioning and soft delete are off because Iceberg keeps its own snapshots; both would bill
  replaced files as storage.
