# ADR-009: AIS bridge on a small VM, filtered to tankers near terminals

Status: Accepted. The VM is prepared in Terraform and off by default.

## Context

Kystverket (the Norwegian Coastal Administration) publishes live AIS for Norwegian waters as raw
NMEA over TCP, 153.44.253.27:5631, under the NLOD licence and without registration. It is a
stream: whatever nobody is reading is gone, so the scheduled GitHub Actions jobs (ADR-007)
cannot collect it. The whole feed is far more than the free Kafka tier and bronze should hold.

Checked on 2026-12-15:

- the feed's address timed out from here and from all 25 check-host.net probes worldwide, so it
  was down or closed that day. Decoding is tested on lines recorded from it in 2024;
- Google's Always Free tier covers one e2-micro, 30 GB of standard disk and 1 GB of outbound
  data a month in us-central1, and 6 Secret Manager versions;
- the VPC price list charges USD 0.005 an hour for an external IPv4 address in use on a VM,
  about USD 3.65 a month, and names no exception for free-tier VMs.

## Decision

- **An always-on bridge on one e2-micro**, run by systemd. It reconnects with growing waits and
  treats 60 silent seconds as a dead connection.
- **Filter at the source.** Only ships of AIS type 80-89 within 30 km of a terminal in
  `dbt/seeds/oil_terminals.csv` are sent, at most one position per ship per ten minutes.
  Positions carry no ship type, so the bridge remembers the static messages ships send about
  every six minutes, and adds those particulars to each event.
- **The event id is the ship and the ten-minute slot.** A bridge restart repeats an id instead
  of adding a row.
- **Zones are decided in dbt, not in the bridge.** The 30 km watch area is wider than the 5 km
  zones, so leaving is observed rather than guessed, and zones can change without losing
  history. `zone_event` states how long before each event the ship was last seen.
- **Losing a position is fine.** Failed deliveries are counted, not retried for ever: the next
  slot replaces them.
- **The VM has its own identity and network.** Its service account reads its code and four
  secrets, not the lakehouse. No inbound ports except SSH through IAP. Terraform creates the
  secrets empty; the values are added by hand and never reach the state.
- **Terraform ships the code** as a zip in the bucket. That avoids an image registry, and a code
  change replaces the VM, which holds no state.
- **Off by default** (`enable_ais_bridge = false`), so cost is a deliberate choice.

## Consequences

- The VM itself is free, but plan for up to USD 3.65 a month for its address until the first
  bill shows otherwise. Cloud NAT instead would need an address too.
- The dbt models read a bronze table the bridge fills, so it is created empty first
  (`python -m streaming.consume --create-ais-table`).
- There is no freshness check on AIS yet. Add one when the bridge runs for real; until then an
  outage shows only in `journalctl -u ais-bridge`.
- Crossings are dated to within ten minutes, or the length of an outage. A ship that enters and
  leaves between two slots is missed.
- If the feed stays closed, BarentsWatch serves the same AIS data through an API that needs a
  free registration; only the input side of the bridge would change.
