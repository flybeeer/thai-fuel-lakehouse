"""LINE alert: which changes are announced, the message, and when offsets are committed."""

import json
from datetime import UTC, date, datetime, timedelta

import httpx
import pytest
from confluent_kafka.schema_registry import SchemaRegistryClient
from kafka_fakes import FakeConsumer, FakeMessage, as_messages, deserializers, produced

from streaming import line_alert
from streaming.config import PUMP_PRICE_CHANGED
from streaming.line_alert import Alert, LineError, MarketContext

CONTEXT = MarketContext(84.12, date(2026, 12, 10), 34.01)
TOMORROW = date(2026, 12, 12)
ALERT = Alert("123e4567-e89b-12d3-a456-426614174000", "hello")


def change(product="Hi Diesel S", new=33.0, delta=0.5, effective=TOMORROW, minute=0):
    return {
        "event_id": f"{product}|{effective}|{new}",
        "product_name": product,
        "new_price_thb": new,
        "change_thb": delta,
        "effective_date": effective,
        "observed_at": datetime(2026, 12, 11, 12, minute, tzinfo=UTC),
    }


@pytest.fixture
def registry():
    return SchemaRegistryClient.new_client({"url": "mock://line-alert-tests"})


def price_messages(registry):
    return [m for m in as_messages(produced(registry)) if m.topic() == PUMP_PRICE_CHANGED.name]


def announced_now(registry):
    """A moment on the day before the recorded change takes effect."""
    [message] = price_messages(registry)
    record = deserializers(registry)[PUMP_PRICE_CHANGED.name](message.value(), None)
    day = record["effective_date"] - timedelta(days=1)
    return datetime(day.year, day.month, day.day, 12, 0, tzinfo=UTC)


def run(consumer, registry, now, send, **options):
    return line_alert.run_alerts(
        consumer, deserializers(registry), send, lambda: CONTEXT, now, idle_seconds=0, **options
    )


def test_old_changes_are_dropped_and_revisions_win():
    old = change(effective=date(2026, 12, 10))
    first, revised = change(new=33.0), change(new=33.4, delta=0.9, minute=30)
    cut = change(product="Gasohol 95 S EVO", new=35.0, delta=-0.3)
    grouped = line_alert.announcements([revised, cut, old, first], today=date(2026, 12, 11))
    assert grouped == {TOMORROW: [revised, cut]}


def test_retry_key_depends_on_the_set_of_changes_only():
    a, b = change(), change(product="DIESEL B20")
    assert line_alert.retry_key([a, b]) == line_alert.retry_key([b, a])
    assert line_alert.retry_key([a]) != line_alert.retry_key([a, b])


def test_message_text():
    cut = change(product="Gasohol 95 S EVO", new=35.0, delta=-0.3)
    assert line_alert.message_text(TOMORROW, [change(), cut], CONTEXT).splitlines() == [
        "บางจากปรับราคาน้ำมัน มีผล 12 ธ.ค. 2569",
        "",
        "▲ Hi Diesel S +0.50 → 33.00 บาท/ลิตร",
        "▼ Gasohol 95 S EVO -0.30 → 35.00 บาท/ลิตร",
        "",
        "Brent 84.12 USD/bbl (10 ธ.ค. 2569) | 34.01 บาท/USD",
    ]
    assert "Brent" not in line_alert.message_text(TOMORROW, [cut], None)


def test_alert_is_sent_then_committed(registry):
    consumer = FakeConsumer(price_messages(registry))
    commits_at_send = []

    def send(alert):
        commits_at_send.append(consumer.commits)
        return True

    [alert] = run(consumer, registry, announced_now(registry), send)
    assert "33.00 บาท/ลิตร" in alert.text
    assert commits_at_send == [0]
    assert consumer.commits == 1


def test_failed_send_commits_nothing(registry):
    def send(alert):
        raise LineError("quota")

    consumer = FakeConsumer(price_messages(registry))
    with pytest.raises(LineError):
        run(consumer, registry, announced_now(registry), send)
    assert consumer.commits == 0


def test_dry_run_commits_nothing(registry):
    consumer = FakeConsumer(price_messages(registry))
    assert run(consumer, registry, announced_now(registry), lambda alert: False, commit=False)
    assert consumer.commits == 0


def test_old_and_bad_messages_are_committed_without_an_alert(registry):
    garbage = FakeMessage(PUMP_PRICE_CHANGED.name, b"not avro")
    consumer = FakeConsumer([garbage, *price_messages(registry)])
    later = announced_now(registry) + timedelta(days=5)
    assert run(consumer, registry, later, lambda alert: pytest.fail("sent")) == []
    assert consumer.commits == 1


def test_unreadable_gold_still_sends_the_alert():
    def broken():
        raise OSError("bucket unreachable")

    assert line_alert.context_or_none(broken) is None


def test_market_context_uses_the_latest_gold_day(monkeypatch):
    row = {"brent_usd_per_bbl": 80.0, "brent_trade_date": date(2026, 12, 9), "thb_per_usd": 33.9}
    latest = {**row, "brent_usd_per_bbl": 84.12}
    asked = []

    def fake_read(directory, order_by):
        asked.append((directory, order_by))
        return [row, latest]

    monkeypatch.setattr(line_alert, "read_table_dir", fake_read)
    assert line_alert.market_context("gs://bucket").brent_usd_per_bbl == 84.12
    assert asked == [("gs://bucket/gold/fct_pump_price_daily", "price_date")]


def client_answering(*answers):
    """Client whose requests are answered in order; an exception is raised instead."""
    requests = []
    queue = list(answers)

    def handler(request):
        requests.append(request)
        answer = queue.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return httpx.Response(answer, json={"message": "x"})

    return httpx.Client(transport=httpx.MockTransport(handler)), requests


def test_broadcast_retries_outages_with_the_same_key():
    client, requests = client_answering(500, httpx.ReadTimeout("slow"), 200)
    waits = []
    assert line_alert.broadcast(client, "token", ALERT, waits.append) is True
    assert {request.headers["X-Line-Retry-Key"] for request in requests} == {ALERT.retry_key}
    assert requests[0].headers["Authorization"] == "Bearer token"
    assert json.loads(requests[0].content) == {"messages": [{"type": "text", "text": "hello"}]}
    assert waits == list(line_alert.RETRY_WAITS_SECONDS)


def test_already_accepted_alert_is_not_an_error():
    client, _ = client_answering(409)
    assert line_alert.broadcast(client, "token", ALERT) is False


@pytest.mark.parametrize("status", [400, 401, 429])
def test_client_errors_fail_without_retry_or_token_leak(status):
    client, requests = client_answering(status)
    with pytest.raises(LineError) as error:
        line_alert.broadcast(client, "s3cret", ALERT)
    assert len(requests) == 1
    assert "s3cret" not in str(error.value)


def test_outage_fails_after_the_last_retry():
    client, requests = client_answering(500, 502, 503)
    with pytest.raises(LineError, match="503"):
        line_alert.broadcast(client, "token", ALERT, lambda seconds: None)
    assert len(requests) == 3
