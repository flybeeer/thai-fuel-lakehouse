"""AIS bridge: decoding recorded Kystverket lines, the tanker filter, and reconnects.

fixtures/ais_kystverket.nmea holds lines recorded from the open feed in 2024; tankers are
encoded with pyais.
"""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from kafka_fakes import FakeConsumer, FakeProducer, as_messages, deserializers
from pyais import encode_dict

from ingestion.lake import read_table_dir, table_dir
from streaming import ais_bridge, consume, events
from streaming.ais import Decoder, TankerTracker, distance_km, load_terminals
from streaming.config import AIS_MESSAGES, SCHEMAS

RECORDED = (Path(__file__).parent / "fixtures" / "ais_kystverket.nmea").read_bytes().splitlines()
RECORDED_AT = datetime(2024, 2, 14, 1, 16, 38, tzinfo=UTC)
NOW = datetime(2026, 12, 15, 3, 0, tzinfo=UTC)
TANKER = 257000001
MONGSTAD = {"lat": 60.81, "lon": 5.03}


def tagged(sentence, at, station="2573555"):
    return f"\\s:{station},c:{int(at.timestamp())}*00\\{sentence}".encode()


def static_lines(at=NOW, ship_type=80, station="2573555"):
    fields = {
        "type": 5,
        "mmsi": TANKER,
        "imo": 9000001,
        "shipname": "TEST TANKER",
        "ship_type": ship_type,
        "draught": 10.2,
        "to_bow": 200,
        "to_stern": 50,
        "destination": "MONGSTAD",
    }
    return [
        tagged(sentence, at, station)
        for sentence in encode_dict(fields, sentence_type="VDM", seq_id=4)
    ]


def position_line(at=NOW, **fields):
    fields = {"type": 1, "mmsi": TANKER, "speed": 0.1, "course": 360, "status": 5} | fields
    return tagged(encode_dict(MONGSTAD | fields, sentence_type="VDM")[0], at)


def collect(lines, now=NOW):
    sent = []
    ais_bridge.run(
        iter(lines),
        Decoder(),
        TankerTracker(load_terminals()),
        sent.append,
        ais_bridge.Stats(),
        now=lambda: now,
    )
    return sent


def test_recorded_lines_decode_with_the_station_time():
    decoder = Decoder()
    decoded = [decoder.feed(line, RECORDED_AT) for line in RECORDED]
    messages = [item[0] for item in decoded if item]
    assert [message.msg_type for message in messages] == [1, 5, 1, 1]
    assert messages[1].shipname == "BASTO II"
    assert all(item[1] == RECORDED_AT for item in decoded if item)
    assert decoder.bad_lines == 0


def test_recorded_lines_hold_no_tanker():
    assert collect(RECORDED, RECORDED_AT) == []


def test_tanker_near_terminal_becomes_a_valid_event():
    [event] = collect([*static_lines(), position_line()])
    assert events.is_valid(SCHEMAS[AIS_MESSAGES.name], event)
    assert event["received_at"] == NOW
    assert (event["imo"], event["ship_name"], event["length_m"]) == (9000001, "TEST TANKER", 250)
    assert event["nav_status"] == 5
    # "Not available" codes become nulls.
    assert event["course_degrees"] is None
    assert event["beam_m"] is None
    assert event["call_sign"] is None


@pytest.mark.parametrize(
    "lines",
    [
        [position_line()],  # ship type not known yet
        [*static_lines(ship_type=70), position_line()],  # cargo ship
        [*static_lines(), position_line(lat=58.0, lon=2.0)],  # open sea
        [*static_lines(), position_line(lat=91.0, lon=181.0)],  # no position
        [*static_lines(), *static_lines(ship_type=70), position_line()],  # corrected type
    ],
)
def test_everything_else_is_dropped(lines):
    assert collect(lines) == []


def test_one_event_per_slot_and_a_restart_repeats_its_id():
    minutes = [0, 3, 9, 10, 25]
    lines = [position_line(NOW + timedelta(minutes=m)) for m in minutes]
    late = position_line(NOW + timedelta(minutes=5))
    sent = collect([*static_lines(), *lines, late])
    assert [event["received_at"] - NOW for event in sent] == [
        timedelta(minutes=m) for m in (0, 10, 25)
    ]
    [restarted] = collect([*static_lines(), lines[1]])
    assert restarted["event_id"] == sent[0]["event_id"]


def test_fragments_of_two_stations_do_not_mix():
    first, second = static_lines(station="1"), static_lines(station="2")
    decoder = Decoder()
    interleaved = [first[0], second[0], first[1], second[1]]
    assert [decoder.feed(line, NOW) is not None for line in interleaved] == [
        False,
        False,
        True,
        True,
    ]
    # A tail without its head is ignored, not an error.
    assert decoder.feed(first[1], NOW) is None
    assert decoder.bad_lines == 0


def test_damaged_lines_are_counted_or_ignored():
    decoder = Decoder()
    damaged = position_line().replace(b",0*", b",0*Z")
    for line in (damaged, b"", b"\\s:1", b"garbage", b"!BSVDM,1,1,,A,,0*00", b"\xff\xfe,,,,,,"):
        assert decoder.feed(line, NOW) is None
    assert decoder.bad_lines == 1


def test_station_clock_far_off_is_replaced():
    [event] = collect([*static_lines(), position_line(NOW - timedelta(days=400))])
    assert event["received_at"] == NOW


def test_distance():
    # Mongstad to Sture is about 24 km.
    assert distance_km(60.8113, 5.0330, 60.6214, 4.8378) == pytest.approx(23.6, abs=0.5)


class FakeSocket:
    def __init__(self, *chunks):
        self.chunks = list(chunks)
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.closed = True

    def recv(self, size):
        chunk = self.chunks.pop(0) if self.chunks else b""
        if isinstance(chunk, Exception):
            raise chunk
        return chunk


def test_reconnects_with_growing_waits_that_reset_on_data():
    first = FakeSocket(b"one\ntw", b"o\npartial", TimeoutError())
    third = FakeSocket(b"three\n")
    attempts = iter([first, ConnectionRefusedError(), TimeoutError(), third])
    waits = []

    def connect():
        attempt = next(attempts, None)
        if attempt is None:
            raise KeyboardInterrupt
        if isinstance(attempt, Exception):
            raise attempt
        return attempt

    received = []
    with pytest.raises(KeyboardInterrupt):
        for line in ais_bridge.stream_lines(connect, sleep=waits.append):
            received.append(line)
    assert received == [b"one", b"two", b"three"]
    assert waits == [5.0, 10.0, 20.0, 5.0]
    assert first.closed and third.closed


def test_full_producer_queue_loses_the_event_but_not_the_bridge():
    class FullProducer:
        def produce(self, *args, **kwargs):
            raise BufferError("queue full")

    stats = ais_bridge.Stats()
    send = ais_bridge.kafka_sender(FullProducer(), lambda event, context: b"", stats)
    send({"mmsi": TANKER})
    assert (stats.sent, stats.failed) == (0, 1)


def test_bridge_to_bronze(tmp_path):
    registry = SchemaRegistryClient.new_client({"url": "mock://ais-tests"})
    producer, stats = FakeProducer(), ais_bridge.Stats()
    serializer = AvroSerializer(registry, events.schema_text(SCHEMAS[AIS_MESSAGES.name]))
    send = ais_bridge.kafka_sender(producer, serializer, stats)
    for event in collect([*static_lines(), position_line()]):
        send(event)
    assert stats.sent == 1
    assert producer.sent[0]["key"] == str(TANKER).encode()

    warehouse = (tmp_path / "warehouse").as_uri()
    consume.create_ais_table(warehouse, tmp_path / "dlt")
    batch = consume.run_micro_batch(
        FakeConsumer(as_messages(producer.sent)),
        FakeProducer(),
        deserializers(registry),
        warehouse,
        tmp_path / "dlt",
        idle_seconds=0,
    )
    assert batch.dead == []
    [row] = read_table_dir(table_dir(warehouse, "ais_tanker_position"))
    assert (row["mmsi"], row["ship_type"], row["received_at"]) == (TANKER, 80, NOW)
    # Creating the table again keeps its rows.
    consume.create_ais_table(warehouse, tmp_path / "dlt")
    assert len(read_table_dir(table_dir(warehouse, "ais_tanker_position"))) == 1
