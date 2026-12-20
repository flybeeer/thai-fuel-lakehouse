"""Bangchak backfill from the notifier's git history (ADR-019), on a throwaway git repository."""

import json
import os
import shutil
import subprocess
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from ingestion import bangchak, bangchak_backfill
from ingestion.lake import read_table_dir, table_dir

FIXTURES = Path(__file__).parent / "fixtures"
GIT = shutil.which("git")
IDENTITY = ["-c", "user.name=test", "-c", "user.email=test@example.com"]


def git(repo: Path, *args: str, env: dict | None = None) -> None:
    # Fixed arguments on a throwaway repository.
    subprocess.run([GIT, *args], cwd=repo, env=env, check=True, capture_output=True)  # noqa: S603


def commit(repo: Path, history: dict, when: str) -> None:
    (repo / "history.json").write_text(json.dumps(history), encoding="utf-8")
    dates = {"GIT_AUTHOR_DATE": when, "GIT_COMMITTER_DATE": when}
    git(repo, "add", "history.json")
    git(repo, *IDENTITY, "commit", "-qm", "log", env={**os.environ, **dates})


@pytest.fixture
def notifier(tmp_path):
    repo = tmp_path / "notifier"
    repo.mkdir()
    git(repo, "init", "-q")
    # Just after midnight the old price is still "today"; the morning run corrects it.
    commit(
        repo,
        {
            "2026-12-10": {"Gasohol 95 S EVO": 38.5, "Brent": 90.1},
            "2026-12-11": {"Gasohol 95 S EVO": 38.5, "Brent": 90.4},
        },
        "2026-12-10T18:00:00+00:00",
    )
    commit(
        repo,
        {
            "2026-12-10": {"Gasohol 95 S EVO": 38.5, "Brent": 90.1},
            "2026-12-11": {"Gasohol 95 S EVO": 38.19, "Brent": 90.4},
        },
        "2026-12-11T02:00:00+00:00",
    )
    # The file keeps a rolling window, so the 10th drops out of the latest version.
    commit(
        repo,
        {
            "2026-12-11": {"Gasohol 95 S EVO": 38.19, "Brent": 90.4},
            "2026-12-12": {"Gasohol 95 S EVO": 38.19, " Hi Diesel S ": 38.64, "WTI": 85.0},
        },
        "2026-12-12T13:00:00+00:00",
    )
    return repo


def test_every_day_ever_written_is_kept_with_its_last_value(notifier):
    days = bangchak_backfill.days_from_history(notifier)

    assert sorted(days) == [date(2026, 12, 10), date(2026, 12, 11), date(2026, 12, 12)]
    assert days[date(2026, 12, 10)].prices == {"Gasohol 95 S EVO": 38.5}
    assert days[date(2026, 12, 11)].prices == {"Gasohol 95 S EVO": 38.19}
    assert days[date(2026, 12, 11)].committed_at_utc == datetime(2026, 12, 11, 2, tzinfo=UTC)
    # Market prices are not Bangchak's, and names are trimmed like the daily fetch trims them.
    assert days[date(2026, 12, 12)].prices == {"Gasohol 95 S EVO": 38.19, "Hi Diesel S": 38.64}


def test_rows_stay_inside_the_range_and_name_their_source(notifier):
    days = bangchak_backfill.days_from_history(notifier)
    rows = bangchak_backfill.to_bronze(days, first=date(2026, 12, 11), last=date(2026, 12, 11))

    assert len(rows) == 1
    [row] = rows
    assert set(row) == set(bangchak.COLUMNS)
    assert row["snapshot_date"] == date(2026, 12, 11)
    assert row["price_today_thb"] == 38.19
    assert row["oil_price_id"] is None
    sha = days[date(2026, 12, 11)].commit[:12]
    assert row["backfill_source"] == f"{bangchak_backfill.PAGE} via thai-gas-price-notify@{sha}"


def test_default_range_ends_before_the_first_fetched_snapshot():
    payload = json.loads((FIXTURES / "bangchak_redacted.json").read_text(encoding="utf-8"))
    first_fetch = bangchak.to_bronze(payload["payload"], datetime.now(UTC))[0]["snapshot_date"]
    assert bangchak_backfill.LAST_DAY < first_fetch


def test_backfill_and_daily_fetch_share_the_table(notifier, tmp_path):
    warehouse = (tmp_path / "warehouse").as_uri()
    pipelines = tmp_path / "dlt"
    payload = json.loads((FIXTURES / "bangchak_redacted.json").read_text(encoding="utf-8"))
    fetched_at = datetime(2026, 12, 13, tzinfo=UTC)
    bangchak.load(payload["payload"], warehouse, fetched_at, pipelines)

    rows = bangchak_backfill.to_bronze(bangchak_backfill.days_from_history(notifier))
    bangchak_backfill.load(rows, warehouse, pipelines)
    bangchak_backfill.load(rows, warehouse, pipelines)  # idempotent
    # The daily fetch still loads after the backfill added its column.
    bangchak.load(payload["payload"], warehouse, fetched_at, pipelines)

    table = read_table_dir(table_dir(warehouse, bangchak.TABLE), "snapshot_date")
    backfilled = [row for row in table if row["backfill_source"]]
    fetched = [row for row in table if not row["backfill_source"]]
    assert len(backfilled) == len(rows) == 4
    assert {row["snapshot_date"] for row in fetched} == {date(2026, 12, 13)}
    assert all(row["oil_price_id"] for row in fetched)
