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
