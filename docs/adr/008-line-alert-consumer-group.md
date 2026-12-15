# ADR-008: LINE alert as its own consumer group, deduplicated by LINE's retry key

Status: Accepted.

## Context

Bangchak announces price changes the evening before they take effect. An alert is useful only
before then, and only if it arrives once. Three things can cause duplicates:

- producers are stateless (ADR-007), so the 19:00 and 23:00 runs send the same announcement;
- a crash between sending and committing offsets replays the batch;
- a request to LINE can time out after LINE accepted it.

LINE accepts an `X-Line-Retry-Key` UUID on broadcasts. For 24 hours, a second request with the
same key gets 409 and is not delivered.

## Decision

- **Own consumer group** (`line-alert`) on `pump.price_changed`, run as a separate step of
  `stream.yml` after the bronze consumer. Either can fail without holding back the other.
- **Send, then commit.** If LINE fails, the offsets stay and the next run tries again.
- **The retry key is a UUIDv5 of the sorted event ids in the alert.** All three cases above
  produce the same set of events, so the same key. No sent-alerts table is needed.
- **One message per effective date, listing every change.** The producer re-sends everything
  announced, so if a product is added or revised at 23:00, the second message is a complete
  update rather than a fragment.
- **Skip what is already in effect before today (Bangkok).** A first run or a long outage does
  not send old news. Undecodable messages are skipped; the bronze consumer sends them to the DLQ.
- **Brent and USD/THB come from gold, best effort.** If gold cannot be read, the alert goes out
  without that line.
- **Broadcast, not push.** Friends of the account are the subscribers, so no user ids are stored.

## Consequences

- Deduplication lasts 24 hours. That covers the two evening runs and a next-day replay of the
  same evening, but not a manual offset reset days later; the effective-date filter covers that.
- Each broadcast costs one message of the monthly quota per friend. When the quota is used up,
  LINE answers 429 and the run fails visibly.
- A bad token or a used-up quota turns the `stream` run red after bronze has been loaded.
- Alerts are as late as the schedule: up to four hours after Bangchak's announcement, more if
  GitHub delays or drops a scheduled run.
