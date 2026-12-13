"""Schema contracts for external sources.

Sources here are free, undocumented or unofficial, so a silent shape change is the most likely
failure. Every source checks its raw records before transforming them and stops the load when
the shape differs, instead of writing nulls into bronze.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any


class SchemaChangedError(ValueError):
    """Raised when a source returns records that no longer match the expected fields."""


def check_fields(
    source: str, records: Iterable[Mapping[str, Any]], expected: frozenset[str]
) -> None:
    """Fail on the first record whose field names differ from ``expected``.

    Extra fields fail too: a new field often means a renamed one, and we want to see it.
    """
    for index, record in enumerate(records):
        actual = frozenset(record)
        if actual != expected:
            missing = sorted(expected - actual)
            extra = sorted(actual - expected)
            raise SchemaChangedError(
                f"{source}: record {index} has missing={missing} extra={extra}"
            )


def check_required_fields(
    source: str, records: Iterable[Mapping[str, Any]], required: frozenset[str]
) -> None:
    """Fail on the first record missing any of ``required``; extra fields are allowed.

    For payloads that also carry presentation fields (icons, banners) we do not load: those
    change for marketing reasons, and failing on them would only add noise.
    """
    for index, record in enumerate(records):
        missing = sorted(required - frozenset(record))
        if missing:
            raise SchemaChangedError(f"{source}: record {index} has missing={missing}")


def check_not_null(
    source: str, records: Iterable[Mapping[str, Any]], fields: Iterable[str]
) -> None:
    required = tuple(fields)
    for index, record in enumerate(records):
        nulls = [name for name in required if record.get(name) is None]
        if nulls:
            raise SchemaChangedError(f"{source}: record {index} has null {nulls}")
