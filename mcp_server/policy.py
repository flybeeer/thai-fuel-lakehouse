"""Which tables and columns an AI assistant may see, read from the dbt project.

A model is served when its config has ``meta.mcp: true``, and then only its columns classified
``public``. Anything unmarked stays hidden, so a new table or column is never served by accident.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

SERVED = "public"
# internal: load bookkeeping. restricted: identifies a ship, or is free text typed on board.
CLASSIFICATIONS = (SERVED, "internal", "restricted")


class PolicyError(RuntimeError):
    pass


@dataclass(frozen=True)
class Column:
    name: str
    data_type: str
    description: str


@dataclass(frozen=True)
class Table:
    schema: str
    name: str
    description: str
    columns: tuple[Column, ...]

    @property
    def full_name(self) -> str:
        return f"{self.schema}.{self.name}"


def classification(column: dict[str, Any]) -> str | None:
    level = column.get("config", {}).get("meta", {}).get("classification")
    if level is not None and level not in CLASSIFICATIONS:
        raise PolicyError(f"column {column['name']}: unknown classification {level!r}")
    return level


def served_tables(manifest: dict[str, Any]) -> list[Table]:
    tables = []
    for node in manifest["nodes"].values():
        # `is True`: a typo such as mcp: "no" must not open a table.
        if (
            node["resource_type"] != "model"
            or node["config"].get("meta", {}).get("mcp") is not True
        ):
            continue
        columns = tuple(
            Column(column["name"], column["data_type"], (column["description"] or "").strip())
            for column in node["columns"].values()
            if classification(column) == SERVED
        )
        if not columns:
            raise PolicyError(f"{node['alias']} is served but has no {SERVED} column")
        tables.append(
            Table(node["schema"], node["alias"], (node["description"] or "").strip(), columns)
        )
    return sorted(tables, key=lambda table: table.full_name)
