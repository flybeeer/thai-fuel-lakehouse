"""Append-only record of every tool call: who asked what, and what came back.

One JSON object per line. Results are not stored, only their size.
"""

from __future__ import annotations

import json
import os
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from transform.build import REPO_DIR

DEFAULT_PATH = REPO_DIR / "logs" / "mcp_audit.jsonl"


def audit_path() -> Path:
    return Path(os.getenv("MCP_AUDIT_LOG", "").strip() or DEFAULT_PATH)


class AuditLog:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = threading.Lock()

    def write(self, **entry: Any) -> None:
        line = json.dumps(
            {"at": datetime.now(UTC).isoformat(timespec="milliseconds"), **entry},
            ensure_ascii=False,
            default=str,
        )
        with self._lock:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with self.path.open("a", encoding="utf-8", newline="\n") as file:
                file.write(line + "\n")
