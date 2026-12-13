"""DuckDB access to the warehouse: GCS gets a token secret, local paths never ask for one."""

import pytest

from ingestion import lake


def refuse_token() -> str:
    raise AssertionError("a local path must not request GCS credentials")


def test_local_path_needs_no_credentials(tmp_path):
    con = lake.duckdb_for(str(tmp_path), token=refuse_token)
    assert con.execute("select count(*) from duckdb_secrets()").fetchone()[0] == 0


def test_gcs_path_registers_token_secret():
    con = lake.duckdb_for("gs://bucket/bronze/table", token=lambda: "fake-token")
    secrets = con.execute("select name, type from duckdb_secrets()").fetchall()
    assert secrets == [("lakehouse_gcs", "gcs")]


@pytest.mark.parametrize(
    ("env", "expected"),
    [
        (
            {"LAKEHOUSE_WAREHOUSE": "file:///C:/data/wh/", "LAKEHOUSE_BUCKET": "b"},
            "file:///C:/data/wh",
        ),
        ({"LAKEHOUSE_WAREHOUSE": "", "LAKEHOUSE_BUCKET": "thai-fuel"}, "gs://thai-fuel"),
    ],
)
def test_warehouse_url_prefers_explicit_override(monkeypatch, env, expected):
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    assert lake.warehouse_url() == expected


def test_warehouse_url_without_settings_fails(monkeypatch):
    monkeypatch.delenv("LAKEHOUSE_WAREHOUSE", raising=False)
    monkeypatch.delenv("LAKEHOUSE_BUCKET", raising=False)
    with pytest.raises(RuntimeError, match="LAKEHOUSE_BUCKET"):
        lake.warehouse_url()


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("file:///C:/data/wh/bronze/t", "C:/data/wh/bronze/t"),
        ("file:///srv/wh/bronze/t", "/srv/wh/bronze/t"),
        ("gs://bucket/bronze/t", "gs://bucket/bronze/t"),
        ("C:/data/wh", "C:/data/wh"),
    ],
)
def test_duckdb_path_keeps_absolute_paths_absolute(url, expected):
    assert lake.duckdb_path(url) == expected
