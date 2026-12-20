"""Bangchak pump prices before collection began, from the owner's notifier repository (ADR-019).

Bangchak's API serves only today's prices. Its price history page
(https://www.bangchak.co.th/th/oilprice/historical) lists every price change, but it is built for
people: script requests get a CAPTCHA. The owner's LINE notifier, thai-gas-price-notify, has
kept a ``history.json`` of Bangchak's ``PriceToday`` per day since 2026-06-19, and was filled
back to 2025-12-24 from that page. The file keeps 120 days, so older days live only in its git
history; every commit is read and the last write of a day wins, because a run just after
midnight could record the old price before a change took effect and a later run corrected it.

Checked on 2026-12-20: carrying the page's 62 changes of 2026 forward matched all 2,674 prices
the notifier holds from 2026-01-09. Earlier days could not be checked, so they are left out, and
the range ends the day before this lakehouse's first snapshot, so fetched rows are never touched.

Rows go into the same bronze table as the daily fetch, one per day and product, with
``backfill_source`` naming the page and the notifier commit. Silver needs no change.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import dlt

from ingestion import bangchak
from ingestion.lake import bronze_pipeline

PAGE = "https://www.bangchak.co.th/th/oilprice/historical"
NOTIFIER = "thai-gas-price-notify"
HISTORY_FILE = "history.json"
FIRST_DAY = date(2026, 1, 9)
# The day before the first snapshot fetched by ingestion/bangchak.py (2026-12-13).
LAST_DAY = date(2026, 12, 12)
# The notifier stores world market prices next to the pump prices; those are not Bangchak's.
MARKET_KEYS = frozenset({"Brent", "WTI", "USDTHB", "ULSD/Heating Oil"})


@dataclass(frozen=True)
class Day:
    prices: dict[str, float]
    commit: str
    committed_at_utc: datetime


def git(repo: Path, *args: str) -> str:
    executable = shutil.which("git")
    if executable is None:
        raise RuntimeError("git is needed to read the notifier's history")
    # The arguments are fixed here or are commit ids git itself printed.
    result = subprocess.run(  # noqa: S603
        [executable, "-C", str(repo), *args], capture_output=True, check=True, encoding="utf-8"
    )
    return result.stdout


def commits(repo: Path) -> list[tuple[str, datetime]]:
    """Commits that changed the history file, oldest first, with their commit time in UTC."""
    lines = git(repo, "log", "--reverse", "--format=%H %cI", "--", HISTORY_FILE).splitlines()
    found = []
    for line in lines:
        sha, stamp = line.split(" ", 1)
        found.append((sha, datetime.fromisoformat(stamp).astimezone(UTC)))
    return found


def days_from_history(repo: Path) -> dict[date, Day]:
    """Every day any version of the file held, as the last commit that wrote it left it."""
    days: dict[date, Day] = {}
    for sha, committed_at in commits(repo):
        try:
            history = json.loads(git(repo, "show", f"{sha}:{HISTORY_FILE}"))
        except json.JSONDecodeError:
            continue  # a broken version was committed and fixed later; the fix is read too
        for day, values in history.items():
            prices = {
                name.strip(): float(price)
                for name, price in values.items()
                if name not in MARKET_KEYS and price is not None
            }
            previous = days.get(date.fromisoformat(day))
            if previous is None or previous.prices != prices:
                days[date.fromisoformat(day)] = Day(prices, sha, committed_at)
    return days


def to_bronze(
    days: dict[date, Day], first: date = FIRST_DAY, last: date = LAST_DAY
) -> list[dict[str, Any]]:
    rows = []
    for day in sorted(d for d in days if first <= d <= last):
        record = days[day]
        for product, price in sorted(record.prices.items()):
            rows.append(
                {
                    "snapshot_date": day,
                    "product_name": product,
                    "price_yesterday_thb": None,
                    "price_today_thb": price,
                    "price_tomorrow_thb": None,
                    "announced_at_utc": None,
                    "oil_price_id": None,
                    "effective_note": None,
                    "fetched_at_utc": record.committed_at_utc,
                    "backfill_source": f"{PAGE} via {NOTIFIER}@{record.commit[:12]}",
                }
            )
    return rows


def load(rows: list[dict[str, Any]], warehouse: str, pipelines_dir: Path | None = None) -> Any:
    @dlt.resource(
        name=bangchak.TABLE,
        primary_key=("snapshot_date", "product_name"),
        write_disposition={"disposition": "merge", "strategy": "upsert"},
        table_format="iceberg",
        columns=bangchak.COLUMNS,
    )
    def resource():
        yield rows

    # The daily fetch's pipeline, so the table keeps one dlt schema.
    return bronze_pipeline(bangchak.SOURCE, warehouse, pipelines_dir).run(resource())
