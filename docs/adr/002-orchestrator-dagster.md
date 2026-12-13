# ADR-002: Dagster as the orchestrator

Status: Accepted.

## Context

The pipeline has batch loads (dlt), dbt models, a Kafka micro-batch consumer every few minutes, and data-quality checks. We want lineage from source to gold to be visible without extra tooling. The author has used Airflow and Azure Data Factory before. Budget is free tier only, and runs are scheduled from GitHub Actions or a small VM.

Options: Airflow, Dagster, Prefect, GitHub Actions alone.

## Decision

Use Dagster with software-defined assets.

- Assets map directly to tables (bronze, silver, gold), so lineage comes from the code itself.
- First-class dlt and dbt integrations turn each dlt resource and dbt model into an asset.
- Runs locally with `dagster dev` and can be triggered from GitHub Actions with `dagster asset materialize`; no always-on scheduler is needed.
- Airflow was rejected: task-centric DAGs show less lineage and it needs a scheduler and metadata DB running.
- GitHub Actions alone was rejected: no asset view, retries or partitions.

## Consequences

- Scheduling in early weeks is GitHub Actions calling Dagster; Dagster+ or a VM daemon can come later.
- The streaming consumer runs as a Dagster asset on a short schedule, not as a long-running sensor, to fit free-tier compute.
