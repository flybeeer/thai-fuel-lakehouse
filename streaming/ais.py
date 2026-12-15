"""AIS decoding and filtering: raw NMEA lines in, tanker positions near terminals out (ADR-009).

Pure logic without sockets or Kafka, so it can be tested on recorded lines. It must not import
ingestion/: the bridge VM installs only the ``ais-bridge`` dependency group.
"""

from __future__ import annotations

import csv
import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pyais
from pyais.exceptions import AISBaseException

from streaming.events import event_id

# The seed dbt uses for zones, so the bridge and the models cannot disagree on terminals.
TERMINALS_FILE = Path(__file__).resolve().parent.parent / "dbt" / "seeds" / "oil_terminals.csv"
# Wider than the zones: seeing a ship outside the zone is what proves that it left.
WATCH_RADIUS_KM = 30.0
SLOT = timedelta(minutes=10)
TANKER_TYPES = range(80, 90)
EARTH_RADIUS_KM = 6371.0
# First payload character of the message types used: class A positions (1-3), static data (5).
WANTED_TYPES = {b"1", b"2", b"3", b"5"}
MAX_CLOCK_SKEW = timedelta(hours=1)
MAX_PENDING = 1000


@dataclass(frozen=True)
class Terminal:
    code: str
    latitude: float
    longitude: float


def load_terminals(path: Path = TERMINALS_FILE) -> list[Terminal]:
    with path.open(encoding="utf-8", newline="") as file:
        return [
            Terminal(row["terminal_code"], float(row["latitude"]), float(row["longitude"]))
            for row in csv.DictReader(file)
        ]


def distance_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance (haversine), the same formula as the dbt macro."""
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    half_dphi, half_dlambda = (phi2 - phi1) / 2, math.radians(lon2 - lon1) / 2
    a = math.sin(half_dphi) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(half_dlambda) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(a))


def parse_tag_block(line: bytes) -> tuple[dict[str, str], bytes]:
    r"""Split ``\s:2573555,c:1707873398*05\!BSVDM,...`` into its tags and the sentence."""
    if not line.startswith(b"\\"):
        return {}, line
    block, separator, sentence = line[1:].partition(b"\\")
    if not separator:
        return {}, b""
    tags = {}
    for item in block.split(b"*")[0].decode("ascii", "replace").split(","):
        name, colon, value = item.partition(":")
        if colon:
            tags[name] = value
    return tags, sentence


def receive_time(tags: Mapping[str, str], now: datetime) -> datetime:
    """The station's receive time, or ``now`` when it is missing or clearly wrong."""
    try:
        stamped = datetime.fromtimestamp(int(tags["c"]), UTC)
    except (KeyError, ValueError, OSError, OverflowError):
        return now
    return stamped if abs(stamped - now) <= MAX_CLOCK_SKEW else now


@dataclass
class Decoder:
    """Turns lines into decoded messages, joining multi-sentence ones.

    Fragments are matched per shore station: the feed mixes many stations, and they reuse the
    same few sequence numbers. Noise on the radio is normal, so bad lines are counted, not raised.
    """

    bad_lines: int = 0
    _pending: dict[tuple[str, bytes, bytes], list[bytes]] = field(default_factory=dict)

    def feed(self, line: bytes, now: datetime) -> tuple[Any, datetime] | None:
        tags, sentence = parse_tag_block(line.strip())
        fields = sentence.split(b",")
        if len(fields) < 7 or not fields[0].endswith(b"VDM"):
            return None
        total, number, sequence, channel, payload = fields[1:6]
        if number == b"1" and payload[:1] not in WANTED_TYPES:
            return None
        sentences = [sentence]
        if total != b"1":
            joined = self._join((tags.get("s", ""), sequence, channel), total, number, sentence)
            if joined is None:
                return None
            sentences = joined
        try:
            message = pyais.decode(*sentences, error_if_checksum_invalid=True)
        except (AISBaseException, ValueError, IndexError):
            self.bad_lines += 1
            return None
        return message, receive_time(tags, now)

    def _join(
        self, key: tuple[str, bytes, bytes], total: bytes, number: bytes, sentence: bytes
    ) -> list[bytes] | None:
        if number == b"1":
            if len(self._pending) >= MAX_PENDING:
                # Second halves that never came; dropping them keeps memory flat for months.
                self._pending.clear()
            self._pending[key] = [sentence]
            return None
        parts = self._pending.get(key)
        # Without the parts before it, this is the tail of an unwanted or broken message.
        if parts is None or number != str(len(parts) + 1).encode():
            self._pending.pop(key, None)
            return None
        parts.append(sentence)
        if number != total:
            return None
        return self._pending.pop(key)


def text_or_none(value: Any) -> str | None:
    cleaned = str(value or "").replace("@", " ").strip()
    return cleaned or None


def positive_or_none(value: Any) -> Any:
    return value if value else None


def static_data(message: Any) -> dict[str, Any]:
    """Ship particulars from a type 5 message; AIS uses 0 and @ for "not available"."""
    return {
        "imo": positive_or_none(int(message.imo)),
        "ship_name": text_or_none(message.shipname),
        "call_sign": text_or_none(message.callsign),
        "ship_type": int(message.ship_type),
        "length_m": positive_or_none(int(message.to_bow) + int(message.to_stern)),
        "beam_m": positive_or_none(int(message.to_port) + int(message.to_starboard)),
        "draught_m": positive_or_none(float(message.draught)),
        "destination": text_or_none(message.destination),
    }


def slot_start(moment: datetime) -> datetime:
    seconds = SLOT.total_seconds()
    return datetime.fromtimestamp(moment.timestamp() // seconds * seconds, UTC)


@dataclass
class TankerTracker:
    """Keeps tankers near a terminal, one position per ship and slot.

    Positions do not say what kind of ship sent them. That comes in a separate message about
    every six minutes, so a ship is ignored until its first one after a start.
    """

    terminals: Iterable[Terminal]
    tankers: dict[int, dict[str, Any]] = field(default_factory=dict)
    _last_slot: dict[int, datetime] = field(default_factory=dict)

    def observe(self, message: Any, received_at: datetime) -> dict[str, Any] | None:
        mmsi = int(message.mmsi)
        if message.msg_type == 5:
            if int(message.ship_type) in TANKER_TYPES:
                self.tankers[mmsi] = static_data(message)
            else:
                self.tankers.pop(mmsi, None)
            return None
        ship = self.tankers.get(mmsi)
        if ship is None:
            return None
        slot = slot_start(received_at)
        # "<=": stations can deliver late, and an older slot has already been sent.
        if mmsi in self._last_slot and slot <= self._last_slot[mmsi]:
            return None
        if not self._is_watched(message.lat, message.lon):
            return None
        self._last_slot[mmsi] = slot
        speed, course = float(message.speed), float(message.course)
        return {
            # One id per slot, so a bridge restart inside a slot does not add a second row.
            "event_id": event_id(mmsi, slot.isoformat()),
            "mmsi": mmsi,
            "received_at": received_at,
            "latitude": float(message.lat),
            "longitude": float(message.lon),
            "speed_knots": speed if speed < 102.3 else None,
            "course_degrees": course if course < 360 else None,
            "nav_status": int(message.status) if int(message.status) != 15 else None,
            **ship,
        }

    def _is_watched(self, latitude: float, longitude: float) -> bool:
        # 91 and 181 mean "no position".
        if abs(latitude) > 90 or abs(longitude) > 180:
            return False
        return any(
            distance_km(latitude, longitude, terminal.latitude, terminal.longitude)
            <= WATCH_RADIUS_KM
            for terminal in self.terminals
        )
