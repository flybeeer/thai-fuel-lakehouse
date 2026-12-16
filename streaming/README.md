# streaming

Kafka on the Aiven free tier (ADR-007): producers, the micro-batch consumer, and topic setup.

| Topic | Schema | Producer | Lands in |
| --- | --- | --- | --- |
| `market.ticks` | `schemas/market_tick.avsc` | `produce ticks`: latest 1-minute bar of `BZ=F` and `THB=X` | `bronze/market_ticks` |
| `pump.price_changed` | `schemas/pump_price_changed.avsc` | `produce pump`: Bangchak "tomorrow" differing from "today" | `bronze/pump_price_changed` |
| `ais.messages` | `schemas/ais_tanker_position.avsc` | `ais_bridge`: tankers within 30 km of a Norwegian terminal, one position per ten minutes | `bronze/ais_tanker_position` |
| `lakehouse.dlq` | raw bytes; headers `error`, `source_topic`, `source_partition`, `source_offset` | the consumer | stays in Kafka |

```powershell
uv run python -m streaming.admin             # create missing topics (safe to rerun)
uv run python -m streaming.produce [pump|ticks|all]
uv run python -m streaming.consume           # micro-batches until caught up
uv run dagster job execute -m orchestration.definitions -j stream   # consume, as CI does
```

## LINE alert (ADR-008)

`streaming.line_alert` reads `pump.price_changed` in its own consumer group (`line-alert`), adds
the latest Brent and USD/THB from `gold/fct_pump_price_daily`, and broadcasts one message per
effective date to everyone who added the LINE Official Account as a friend.

```powershell
uv run python -m streaming.line_alert --dry-run   # print only; sends and commits nothing
uv run python -m streaming.line_alert
```

Set up once, by hand:

1. Create a LINE Official Account, enable the Messaging API for it in LINE Official Account
   Manager, and add the account as a friend on your phone.
2. In the LINE Developers Console, open the channel's **Messaging API** tab and issue a
   long-lived **channel access token**.
3. Put it in `.env` as `LINE_CHANNEL_ACCESS_TOKEN`. For GitHub Actions, add it as the secret
   `LINE_CHANNEL_ACCESS_TOKEN` and set the variable `LINE_ALERT_ENABLED` to `true`.

Each broadcast uses one message of the monthly quota per friend.

## AIS bridge (ADR-009)

`streaming.ais_bridge` reads Kystverket's open AIS feed and sends tanker positions near the
terminals in `dbt/seeds/oil_terminals.csv`. dbt turns them into `gold/dim_vessel` and
`gold/zone_event`.

```powershell
uv run python -m streaming.ais_bridge --dry-run --seconds 900   # print events, no Kafka
uv run python -m streaming.ais_bridge                           # run until stopped
uv run python -m streaming.consume --create-ais-table           # once, before dbt reads it
```

It prints nothing until a tanker's static message has arrived, which takes up to six minutes.
To run it all the time, see "AIS bridge" in `infra/terraform/README.md`. `AIS_TCP_HOST` and
`AIS_TCP_PORT` override the feed's address.

Contains data under the Norwegian licence for Open Government data (NLOD) distributed by
Kystverket.

## Set up the Aiven service (by hand, once)

1. Sign up at aiven.io and create a project. In the project, **Create service**, pick
   Apache Kafka, service tier **Free**. Only one free Kafka service per organization.
2. On the service page, enable the **Schema Registry (Karapace)** if it is off.
3. From **Connection information** download the CA certificate, access certificate and access
   key into `.kafka/` as `ca.pem`, `service.cert`, `service.key` (git-ignored).
4. Fill the Kafka block of `.env` (see `.env.example`), then run `python -m streaming.admin`.

For GitHub Actions (`.github/workflows/stream.yml`):

| Kind | Name | Value |
| --- | --- | --- |
| Secret | `KAFKA_BOOTSTRAP_SERVERS` | service URI `host:port`; secret so that logs mask it |
| Secret | `SCHEMA_REGISTRY_URL` | Karapace URL `https://host:port`, no trailing slash; likewise |
| Variable | `SCHEMA_REGISTRY_USER` | usually `avnadmin` |
| Secret | `SCHEMA_REGISTRY_PASSWORD` | the service password |
| Secret | `KAFKA_SSL_CA`, `KAFKA_SSL_CERT`, `KAFKA_SSL_KEY` | contents of the three files |

The free service powers off after 24 hours without traffic; the workflow runs every four hours
to keep it on. If it does power off, start it again in the Console.
