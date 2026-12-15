"""An in-memory copy of the served columns, on a DuckDB connection that can do nothing else.

Hidden columns are never copied, so no query can reach them, whatever it looks like. The
connection that reads the warehouse holds the GCS token; it is closed before any query runs.
"""

from __future__ import annotations

import threading
from collections.abc import Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa

from ingestion.lake import GCS_READ_SCOPE, adc_access_token, duckdb_for, duckdb_path, table_dir
from mcp_server.policy import Table

# MetricFlow writes fully qualified names, and dbt's database is called lakehouse.
DATABASE = "lakehouse"
MEMORY_LIMIT = "512MB"
TIMEOUT_SECONDS = 15.0


class SnapshotError(RuntimeError):
    pass


class QueryError(ValueError):
    """The query was refused or failed; the message is safe and useful to show the assistant."""


@dataclass(frozen=True)
class Result:
    columns: list[str]
    rows: list[list[Any]]
    truncated: bool


def quoted(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def column_list(table: Table) -> str:
    return ", ".join(quoted(column.name) for column in table.columns)


def read_warehouse(tables: Iterable[Table], warehouse: str) -> dict[Table, pa.Table]:
    """The served columns of the published Iceberg tables, with a read-only GCS token."""
    tables = list(tables)
    with duckdb_for(warehouse, lambda: adc_access_token(GCS_READ_SCOPE)) as con:

        def read(table: Table) -> pa.Table:
            path = duckdb_path(table_dir(warehouse, table.name, table.schema))
            # Column names come from the dbt project, not from a user.
            query = f"select {column_list(table)} from iceberg_scan(?, allow_moved_paths := true)"  # noqa: S608
            try:
                with con.cursor() as cursor:
                    # Settings belong to a session, and each cursor is a new one.
                    cursor.execute("set unsafe_enable_version_guessing = true")
                    cursor.execute("set TimeZone = 'UTC'")
                    return cursor.sql(query, params=[path]).to_arrow_table()
            except duckdb.Error as error:
                raise SnapshotError(
                    f"cannot read {table.full_name} from the warehouse; "
                    "has the daily job published it?"
                ) from error

        # Most of the time goes to waiting for small metadata files on GCS.
        with ThreadPoolExecutor(max_workers=8) as pool:
            return dict(zip(tables, pool.map(read, tables), strict=True))


def read_build(tables: Iterable[Table], duckdb_file: Path) -> dict[Table, pa.Table]:
    """The same columns from the DuckDB file of a local dbt build, for use without GCS."""
    with duckdb.connect(str(duckdb_file), read_only=True) as con:
        con.execute("set TimeZone = 'UTC'")
        return {
            table: con.table(table.full_name).project(column_list(table)).to_arrow_table()
            for table in tables
        }


class Snapshot:
    def __init__(self, contents: dict[Table, pa.Table], timeout: float = TIMEOUT_SECONDS) -> None:
        self.loaded_at = datetime.now(UTC)
        self.row_counts = {table.full_name: data.num_rows for table, data in contents.items()}
        self._timeout = timeout
        self._lock = threading.Lock()
        self._con = duckdb.connect()
        self._con.execute(f"attach ':memory:' as {DATABASE}; use {DATABASE}")
        for table, data in contents.items():
            self._con.register("incoming", data)
            self._con.execute(f"create schema if not exists {table.schema}")
            self._con.execute(f"create table {table.full_name} as select * from incoming")  # noqa: S608
            self._con.unregister("incoming")
        self._lock_down()

    def _lock_down(self) -> None:
        for setting in (
            "TimeZone = 'UTC'",
            f"memory_limit = '{MEMORY_LIMIT}'",
            "threads = 2",
            # Without this, a query could name a Python variable of this process as a table.
            "python_enable_replacements = false",
            # No files, URLs, attached databases or extensions.
            "enable_external_access = false",
            # Last: nothing above can be changed back.
            "lock_configuration = true",
        ):
            self._con.execute(f"set {setting}")

    def query(self, sql: str, parameters: Sequence[Any] = (), limit: int = 200) -> Result:
        """Run one SELECT and return at most ``limit`` rows."""
        check_single_select(sql)
        with self._lock:
            # DuckDB calls `with x as (delete ...) select` a SELECT, so the statement type alone
            # proves nothing; the read-only transaction is what stops writes.
            self._con.execute("begin transaction read only")
            timer = threading.Timer(self._timeout, self._con.interrupt)
            timer.start()
            try:
                cursor = self._con.execute(sql, list(parameters))
                columns = [description[0] for description in cursor.description]
                rows = cursor.fetchmany(limit + 1)
            except duckdb.InterruptException as error:
                raise QueryError(f"stopped after {self._timeout:g} seconds") from error
            except duckdb.Error as error:
                raise QueryError(str(error)) from error
            finally:
                timer.cancel()
                self._con.execute("rollback")
        return Result(
            columns, [[plain(value) for value in row] for row in rows[:limit]], len(rows) > limit
        )


def check_single_select(sql: str) -> None:
    try:
        statements = duckdb.extract_statements(sql)
    except duckdb.Error as error:
        raise QueryError(str(error)) from error
    if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
        raise QueryError("only a single SELECT statement is allowed")


def plain(value: Any) -> Any:
    """A value JSON can hold: dates without a time part stay dates."""
    if isinstance(value, datetime):
        is_midnight = value.tzinfo is None and value.time() == datetime.min.time()
        return value.date().isoformat() if is_midnight else value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, float):
        # JSON has no NaN or infinity.
        return value if value == value and abs(value) != float("inf") else None
    if value is None or isinstance(value, bool | int | str):
        return value
    return str(value)
