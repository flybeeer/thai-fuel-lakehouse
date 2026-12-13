# Terraform: GCS lakehouse bucket

Creates, in project `thai-fuel-lakehouse`:

- bucket `thai-fuel-lakehouse-data` in `us-central1` (Always Free region), public access blocked, with `bronze/`, `silver/` and `gold/` prefixes
- service account `lakehouse-pipeline` with `roles/storage.objectUser` on that bucket only
- the Storage, IAM and IAM Credentials APIs (the last one is needed for impersonation)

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
