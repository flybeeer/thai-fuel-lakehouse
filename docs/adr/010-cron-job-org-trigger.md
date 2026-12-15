# ADR-010: cron-job.org starts the workflows

Status: Accepted. Replaces the GitHub cron triggers of ADR-002 and ADR-007; Dagster stays the
orchestrator.

## Context

`daily` and `stream` had `schedule:` triggers on the default branch, with both workflows and
Actions enabled. GitHub started none of the runs due on 2026-12-14 and 2026-12-15, while every
manual start worked. The cause is unknown. Two things cannot wait for it:

- Bangchak's daily snapshot cannot be backfilled;
- the free Kafka service powers off after 24 idle hours.

Options: move the cron minutes away from the full hour, Cloud Scheduler, cron-job.org,
Dagster+, a Dagster daemon on a VM.

## Decision

cron-job.org sends `POST .../actions/workflows/<file>/dispatches` to GitHub's API.

- It is free, needs no infrastructure, and supports custom headers, a request body, a time zone
  per job and failure notifications. Cloud Scheduler would need Terraform and a stored token too.
- The `schedule:` triggers are removed, so a run cannot start twice if GitHub's cron wakes up.
- `stream` takes a boolean input `announcements`. It replaces the check on the cron expression
  that limited Bangchak calls to the 19:00 and 23:00 runs. A manual run defaults to true.
- The jobs are set up by hand; the steps are in `orchestration/README.md`.

## Consequences

- A third party holds a GitHub token. cron-job.org does not document how it stores headers, so
  the token is fine-grained: this repository only, Actions read and write only, with an expiry
  date. Whoever steals it can start, cancel and delete runs, but cannot change code or read
  secrets. Revoke it on GitHub if in doubt.
- The runs stop when the token expires. It has to be renewed before that.
- cron-job.org disables a job after more than 25 failures in a row, so its notifications must be
  on. It only sees whether GitHub accepted the request; GitHub reports failed runs.
- The schedule lives outside the repository, so the README table is its only record in git.
