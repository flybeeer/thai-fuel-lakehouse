"""dbt-duckdb plugin that gives each dbt connection read access to the GCS warehouse.

dbt-duckdb can only take static secrets from profiles.yml, but GCS needs a short-lived ADC
token (ADR-004), so the secret is created here when the connection opens.
"""

from __future__ import annotations

from typing import Any

from dbt.adapters.duckdb.plugins import BasePlugin

from ingestion.lake import GCS_PREFIX, adc_access_token, register_gcs_token


class Plugin(BasePlugin):
    def initialize(self, plugin_config: dict[str, Any]) -> None:
        self._warehouse = str(plugin_config.get("warehouse", ""))
        self._token: str | None = None

    def configure_connection(self, conn: Any) -> None:
        if not self._warehouse.startswith(GCS_PREFIX):
            return
        # One token per dbt invocation: a build takes minutes, the token lasts about an hour.
        if self._token is None:
            self._token = adc_access_token()
        register_gcs_token(conn, self._token)
