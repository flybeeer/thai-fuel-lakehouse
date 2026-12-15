"""What the tools do, without the MCP protocol around it."""

from __future__ import annotations

import contextlib
import tempfile
import threading
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
from metricflow_semantics.errors.error_classes import MetricFlowException

from mcp_server.policy import Table, served_tables
from mcp_server.snapshot import QueryError, Result, Snapshot, quoted
from semantic.export import Metrics
from transform.build import Paths, parse

DEFAULT_LIMIT = 200
MAX_LIMIT = 1000

ReadTables = Callable[[list[Table]], dict[Table, pa.Table]]


class Service:
    """Loads in the background: parsing dbt and reading GCS can outlast a client's start timeout."""

    def __init__(self, read_tables: ReadTables) -> None:
        self._read_tables = read_tables
        self._lock = threading.Lock()
        self._loaded: tuple[list[Table], Metrics, Snapshot] | None = None

    def _load(self) -> tuple[list[Table], Metrics, Snapshot]:
        with self._lock:
            if self._loaded is None:
                with tempfile.TemporaryDirectory(prefix="mcp-parse-") as directory:
                    paths = Paths.under(Path(directory))
                    tables = served_tables(parse(paths))
                    metrics = Metrics(paths.target_dir)
                self._loaded = (tables, metrics, Snapshot(self._read_tables(tables)))
            return self._loaded

    def start_loading(self) -> None:
        """Begin before the first question; a call that comes earlier waits for the same load."""

        def load() -> None:
            # The next call tries again and reports the error to the client.
            with contextlib.suppress(Exception):
                self._load()

        threading.Thread(target=load, daemon=True).start()

    def list_metrics(self) -> dict[str, Any]:
        _, metrics, _ = self._load()
        return {
            "metrics": [
                {**definition, "group_by": metrics.group_bys(str(definition["name"]))}
                for definition in metrics.definitions
            ]
        }

    def query_metrics(
        self,
        metrics: list[str],
        group_by: list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        filters: dict[str, list[str]] | None = None,
        order_by: list[str] | None = None,
        limit: int = DEFAULT_LIMIT,
    ) -> dict[str, Any]:
        _, layer, snapshot = self._load()
        filters = filters or {}
        if unknown := set(filters) - set(group_by):
            raise QueryError(f"filter only on names in group_by; not there: {sorted(unknown)}")
        columns = [*group_by, *metrics]
        ordering = [direction(item, columns) for item in order_by or group_by]
        try:
            compiled = layer.sql(metrics, group_by, parse_date(start_date), parse_date(end_date))
        except MetricFlowException as error:
            raise QueryError(str(error)) from error
        # Filtering after the aggregation is safe because every filter is also a group.
        conditions = [
            f"cast({quoted(name)} as varchar) in ({', '.join('?' * len(values)) or 'null'})"
            for name, values in filters.items()
        ]
        sql = f"select * from (\n{compiled}\n)"  # noqa: S608
        if conditions:
            sql += f"\nwhere {' and '.join(conditions)}"
        if ordering:
            sql += f"\norder by {', '.join(ordering)}"
        parameters = [value for values in filters.values() for value in values]
        return self._answer(snapshot, snapshot.query(sql, parameters, checked_limit(limit)))

    def list_tables(self) -> dict[str, Any]:
        tables, _, snapshot = self._load()
        return {
            "tables": [
                {
                    "name": table.full_name,
                    "description": table.description,
                    "rows": snapshot.row_counts[table.full_name],
                    "columns": [
                        {"name": c.name, "type": c.data_type, "description": c.description}
                        for c in table.columns
                    ],
                }
                for table in tables
            ],
            "data_loaded_at": snapshot.loaded_at.isoformat(timespec="seconds"),
        }

    def run_sql(self, sql: str, limit: int = DEFAULT_LIMIT) -> dict[str, Any]:
        _, _, snapshot = self._load()
        return self._answer(snapshot, snapshot.query(sql, limit=checked_limit(limit)))

    @staticmethod
    def _answer(snapshot: Snapshot, result: Result) -> dict[str, Any]:
        return {
            "columns": result.columns,
            "rows": result.rows,
            "row_count": len(result.rows),
            "truncated": result.truncated,
            "data_loaded_at": snapshot.loaded_at.isoformat(timespec="seconds"),
        }


def direction(item: str, columns: list[str]) -> str:
    """``-name`` sorts descending. Only names already in the query are accepted."""
    name = item.removeprefix("-")
    if name not in columns:
        raise QueryError(f"order_by {name!r} is neither in metrics nor in group_by")
    return f"{quoted(name)} {'desc' if item.startswith('-') else 'asc'} nulls last"


def checked_limit(limit: int) -> int:
    if not 1 <= limit <= MAX_LIMIT:
        raise QueryError(f"limit must be between 1 and {MAX_LIMIT}")
    return limit


def parse_date(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.strptime(value, "%Y-%m-%d")  # noqa: DTZ007 - a calendar day, no zone
    except ValueError as error:
        raise QueryError(f"dates must look like 2026-12-31, not {value!r}") from error
