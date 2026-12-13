"""Week-1 source spike: fetch one sample from each source and save it as a test fixture.

Run on your own machine (not the corporate one):

    cp .env.example .env   # fill in the Bangchak and BOT values
    uv run --extra spike python scripts/spike_sources.py

Each sample is written to tests/fixtures/<source>.json with a small envelope recording when and
how it was fetched. Fixtures for the Bangchak source are git-ignored by default because they can
reveal the endpoint; review before committing.
"""

from __future__ import annotations

import json
import os
import re
import sys
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
from dotenv import load_dotenv

FIXTURES = Path(__file__).resolve().parent.parent / "tests" / "fixtures"
TIMEOUT = httpx.Timeout(20.0)


def envelope(source: str, payload: Any, request_note: str) -> dict[str, Any]:
    """Wrap a raw payload with metadata so the fixture explains itself later."""
    return {
        "source": source,
        "fetched_at_utc": datetime.now(UTC).isoformat(timespec="seconds"),
        "request": request_note,
        "payload": payload,
    }


def save_fixture(source: str, doc: dict[str, Any], directory: Path = FIXTURES) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{source}.json"
    path.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return path


URL_PATTERN = re.compile(r"https?://[^\s\"'\\]+")
REDACTED_URL = "<redacted-url>"


def redact_urls(value: Any) -> Any:
    """Replace every URL, including those inside JSON-in-string fields, with a placeholder.

    Bangchak responses carry asset URLs that can point at the unofficial host; the redacted
    copy is safe to commit so contract tests also run in CI.
    """
    if isinstance(value, dict):
        return {key: redact_urls(item) for key, item in value.items()}
    if isinstance(value, list):
        return [redact_urls(item) for item in value]
    if isinstance(value, str):
        return URL_PATTERN.sub(REDACTED_URL, value)
    return value


def require(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"{name} is not set in .env")
    return value


def fetch_bangchak() -> dict[str, Any]:
    url = require("BANGCHAK_PRICE_URL")
    headers = {"Referer": require("BANGCHAK_REFERER"), "Origin": require("BANGCHAK_ORIGIN")}
    response = httpx.get(url, headers=headers, timeout=TIMEOUT)
    response.raise_for_status()
    # Do not store the URL or headers in the fixture: the repo will become public.
    return envelope("bangchak", response.json(), "GET <BANGCHAK_PRICE_URL> with Referer/Origin")


def fetch_bot_fx() -> dict[str, Any]:
    url = require("BOT_FX_URL")
    key = require("BOT_API_KEY")
    end = date.today()
    start = end - timedelta(days=14)
    # DAILY_REF_RATE is USD/THB only, so it takes no currency parameter.
    params = {"start_period": start.isoformat(), "end_period": end.isoformat()}
    # Gateway since 2025-09-17: the raw key goes in Authorization, no "Bearer" prefix.
    headers = {"Authorization": key, "accept": "application/json"}
    response = httpx.get(url, params=params, headers=headers, timeout=TIMEOUT)
    response.raise_for_status()
    return envelope("bot_fx", response.json(), f"GET <BOT_FX_URL> params={params}")


def fetch_brent() -> dict[str, Any]:
    import yfinance as yf  # optional dependency: uv run --extra spike

    frame = yf.Ticker("BZ=F").history(period="1mo", interval="1d")
    frame = frame.reset_index()
    frame["Date"] = frame["Date"].astype(str)
    rows = frame[["Date", "Open", "High", "Low", "Close", "Volume"]].to_dict(orient="records")
    return envelope("brent", rows, "yfinance BZ=F, period=1mo, interval=1d (delayed quotes)")


SOURCES: dict[str, Callable[[], dict[str, Any]]] = {
    "bangchak": fetch_bangchak,
    "bot_fx": fetch_bot_fx,
    "brent": fetch_brent,
}

EPPO_NOTE = (
    "EPPO: no API call. Open the EPPO petroleum price statistics page, note the download format "
    "(xls/csv), how far back the history goes, and save one file to tests/fixtures/eppo_sample.*"
)


def main(selected: list[str]) -> int:
    load_dotenv()
    names = selected or list(SOURCES)
    failures = 0
    for name in names:
        try:
            doc = SOURCES[name]()
            path = save_fixture(name, doc)
            print(f"ok    {name:<9} -> {path.relative_to(Path.cwd())}")
            if name == "bangchak":
                redacted = save_fixture("bangchak_redacted", redact_urls(doc))
                print(f"ok    {name:<9} -> {redacted.relative_to(Path.cwd())} (commit this one)")
        except Exception as exc:  # noqa: BLE001 - a spike should report every source
            failures += 1
            print(f"fail  {name:<9} {type(exc).__name__}: {exc}")
    print(f"\n{EPPO_NOTE}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
