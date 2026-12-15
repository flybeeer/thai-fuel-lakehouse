"""MCP server over stdio: four read-only tools on governed gold data.

    uv run python -m mcp_server                  # tables published in the warehouse
    uv run python -m mcp_server --local-build    # the last local dbt build, no cloud access

stdout carries the protocol, so nothing here may print to it.
"""

from __future__ import annotations

import argparse
import json
import time
from collections.abc import Callable
from functools import partial
from typing import Any

from dotenv import load_dotenv
from mcp.server.mcpserver import Context, MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

from ingestion.lake import warehouse_url
from mcp_server.audit import AuditLog, audit_path
from mcp_server.service import DEFAULT_LIMIT, Service
from mcp_server.snapshot import QueryError, SnapshotError, read_build, read_warehouse
from transform.build import DBT_DIR, Paths

# About 50,000 tokens. A thousand rows of real data stay far below it; generated text may not.
MAX_ANSWER_CHARS = 200_000

INSTRUCTIONS = """\
Thai fuel prices, Brent crude, USD/THB and tanker arrivals, read-only.
Prefer query_metrics: its metrics have one agreed definition. Call list_metrics first for names
and for what each metric can be grouped by. Use run_sql only for questions no metric answers.
Prices are averages and must not be summed. "Minus crude" covers taxes, the oil fund, refining
and retail margins together; do not call it profit. State the period the data covers.
"""

READ_ONLY = ToolAnnotations(
    read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=False
)


class Gate:
    """Runs a tool and records it. An answer that cannot be recorded is not given."""

    def __init__(self, audit: AuditLog) -> None:
        self._audit = audit

    def run(
        self, context: Context, tool: str, work: Callable[..., dict[str, Any]], **arguments: Any
    ) -> str:
        started = time.perf_counter()
        entry: dict[str, Any] = {
            "client": client_name(context),
            "tool": tool,
            "arguments": arguments,
        }
        try:
            answer = work(**arguments)
            # Compact text: the indented JSON the SDK would write costs twice the tokens.
            text = json.dumps(answer, ensure_ascii=False, separators=(",", ":"))
            if len(text) > MAX_ANSWER_CHARS:
                raise QueryError("the answer is too long; select fewer rows or columns")
        except (QueryError, SnapshotError) as error:
            self._record(entry, started, status="refused_or_failed", error=str(error))
            raise ToolError(str(error)) from error
        except Exception as error:
            self._record(entry, started, status="crashed", error=repr(error))
            raise
        self._record(
            entry,
            started,
            status="ok",
            rows=answer.get("row_count"),
            truncated=answer.get("truncated"),
        )
        return text

    def _record(self, entry: dict[str, Any], started: float, **outcome: Any) -> None:
        elapsed = round((time.perf_counter() - started) * 1000)
        self._audit.write(**entry, **outcome, duration_ms=elapsed)


def client_name(context: Context) -> str | None:
    params = context.session.client_params
    return params.client_info.name if params else None


def build_server(service: Service, audit: AuditLog) -> MCPServer:
    server = MCPServer("thai-fuel-lakehouse", instructions=INSTRUCTIONS, log_level="WARNING")
    gate = Gate(audit)

    @server.tool(annotations=READ_ONLY, structured_output=False)
    def list_metrics(ctx: Context) -> str:
        """List the metrics with their definitions and the names each can be grouped by."""
        return gate.run(ctx, "list_metrics", service.list_metrics)

    @server.tool(annotations=READ_ONLY, structured_output=False)
    def query_metrics(
        ctx: Context,
        metrics: list[str],
        group_by: list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        filters: dict[str, list[str]] | None = None,
        order_by: list[str] | None = None,
        limit: int = DEFAULT_LIMIT,
    ) -> str:
        """Compute metrics, e.g. metrics=["retail_price_thb_per_litre"],
        group_by=["metric_time__month", "product"], filters={"product": ["diesel_b7"]},
        start_date="2026-01-01", order_by=["-metric_time__month"].

        Dates are inclusive, YYYY-MM-DD. Filters only work on names in group_by. A leading "-" in
        order_by sorts descending. limit is at most 1000.
        """
        return gate.run(
            ctx,
            "query_metrics",
            service.query_metrics,
            metrics=metrics,
            group_by=group_by,
            start_date=start_date,
            end_date=end_date,
            filters=filters,
            order_by=order_by,
            limit=limit,
        )

    @server.tool(annotations=READ_ONLY, structured_output=False)
    def list_tables(ctx: Context) -> str:
        """List the tables and columns run_sql can read, with descriptions and row counts."""
        return gate.run(ctx, "list_tables", service.list_tables)

    @server.tool(annotations=READ_ONLY, structured_output=False)
    def run_sql(ctx: Context, sql: str, limit: int = DEFAULT_LIMIT) -> str:
        """Run one DuckDB SELECT on the tables from list_tables, e.g.
        select max(price_date) from gold.fct_pump_price_daily. limit is at most 1000 rows."""
        return gate.run(ctx, "run_sql", service.run_sql, sql=sql, limit=limit)

    return server


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description="Read-only MCP server on gold.")
    parser.add_argument(
        "--local-build", action="store_true", help="serve dbt/target instead of the warehouse"
    )
    if parser.parse_args().local_build:
        reader = partial(read_build, duckdb_file=Paths.under(DBT_DIR / "target").duckdb_file)
    else:
        reader = partial(read_warehouse, warehouse=warehouse_url())
    service = Service(reader)
    service.start_loading()
    build_server(service, AuditLog(audit_path())).run()
