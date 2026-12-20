"""Which HTTP failures are a source being down, rather than a change that needs a person."""

from __future__ import annotations

import httpx


def is_outage(error: Exception) -> bool:
    """True when a site was unreachable or failed on its own side (5xx).

    Such errors pass after a while (EPPO's catalog answered 522 on 2026-12-19 and 2026-12-20).
    A 4xx means the data moved or access changed, which needs a person, so it is not an outage.
    """
    if isinstance(error, httpx.TransportError):
        return True
    if isinstance(error, httpx.HTTPStatusError):
        return error.response.is_server_error
    return False
