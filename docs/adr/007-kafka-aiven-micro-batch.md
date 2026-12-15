# ADR-007: Kafka on the Aiven free tier, Avro in Karapace, micro-batch consumer into bronze

Status: Accepted.

## Context

The roadmap adds a stream next to the daily batch: market ticks, Bangchak price announcements
and, in week 7, AIS positions. Budget is free tiers only. Checked on 2026-12-14 in Aiven's
docs, the Aiven for Apache Kafka free tier:

- allows one service per organization, 5 topics with 2 partitions each, about 250 KiB/s, and
  fixed retention;
- includes the Karapace schema registry and REST proxy;
- uses client certificates by default (SASL must be enabled separately);
- powers off after 24 hours without produce or consume traffic;
- is created in the Console or with `avn service create --plan free-0`, with no Terraform
  support mentioned.

Compute stays on GitHub Actions (ADR-002), so nothing can run all the time.

## Decision

- **Topics (4 of 5):** `market.ticks`, `pump.price_changed`, `ais.messages` (week 7) and one
  shared dead-letter topic `lakehouse.dlq`. `python -m streaming.admin` creates any that are
  missing and never changes existing ones.
- **Avro with the Confluent wire format.** Schemas live in `streaming/schemas/` and register in
  Karapace under `<topic>-value`. The consumer passes the repo schema as reader schema, so
  older writer versions resolve to the current fields.
- **Stateless producers with deterministic event ids.** A price change is identified by
  product, effective date and new price; a tick by symbol and bar time. Re-sending is harmless.
- **Micro-batch consumer as a Dagster asset** (`kafka_micro_batch`). Each batch is polled
  until idle, written to bronze with an upsert on `event_id`, bad messages are sent to the DLQ
  with the error and source position in headers, and only then are offsets committed. This
  gives at-least-once delivery with idempotent writes: bronze sees each event once.
- **Bad data does not stop the stream.** Undecodable messages and business-rule failures
  (non-positive prices) go to the DLQ with their original bytes. Broker errors stop the batch
  before the commit.
- **Schedule:** `.github/workflows/stream.yml` every four hours (started by cron-job.org since
  ADR-010). That keeps the service from
  powering off, and stays well inside the free 2,000 Actions minutes while the repo is private.
  Bangchak is fetched only on the 19:00 and 23:00 Bangkok runs, when announcements come out,
  to keep calls to its unofficial API rare.
- **Auth:** the service's client certificate (mTLS). Locally the files sit in `.kafka/`
  (git-ignored); in CI they come from secrets and are written to the workspace with mode 600.

## Consequences

- Latency is hours, not seconds. Real streaming would need an always-on consumer, which the
  free tiers here do not provide. The design keeps that door open: the consumer logic does not
  care how often it runs.
- Retention is fixed and short, so a consumer outage longer than that loses events. Bronze
  from the daily batch still has the prices; the stream adds timeliness, not the only copy.
- Market ticks are one-minute bars sampled every four hours, not a full tick history.
- Five topics is a hard ceiling: new streams must share topics or replace one.
- The free service is created by hand, so its settings are documented in `streaming/README.md`
  rather than in Terraform.
