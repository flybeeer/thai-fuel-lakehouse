import json

from scripts.spike_sources import envelope, save_fixture


def test_envelope_keeps_payload_and_metadata():
    doc = envelope("demo", {"price": 32.94}, "GET <URL>")
    assert doc["source"] == "demo"
    assert doc["payload"] == {"price": 32.94}
    assert doc["fetched_at_utc"].endswith("+00:00")


def test_save_fixture_writes_thai_text_unescaped(tmp_path):
    doc = envelope("demo", {"product": "แก๊สโซฮอล์ 95"}, "GET <URL>")
    path = save_fixture("demo", doc, directory=tmp_path)
    text = path.read_text(encoding="utf-8")
    assert "แก๊สโซฮอล์ 95" in text
    assert json.loads(text)["payload"]["product"] == "แก๊สโซฮอล์ 95"
