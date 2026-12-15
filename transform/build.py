"""Run ``dbt build`` on DuckDB against the warehouse, then publish the tested models.

    python -m transform.build                  # build and test everything, then publish
    python -m transform.build --no-publish     # build and test only
    python -m transform.build --select silver  # any dbt selection
    python -m transform.build --freshness      # only check that bronze sources are fresh

The warehouse is LAKEHOUSE_WAREHOUSE or gs://$LAKEHOUSE_BUCKET (ingestion.lake.warehouse_url).
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

from ingestion.lake import duckdb_path, warehouse_url
from transform.publish import publish, publishable_models, read_manifest

REPO_DIR = Path(__file__).resolve().parent.parent
DBT_DIR = REPO_DIR / "dbt"
# A subprocess, not dbtRunner: dbt-duckdb keeps its DuckDB connection open for the life of the
# process, which would stop the publish step from opening the same file.
DBT_CLI = "from dbt.cli.main import cli; cli()"
PARSE_ONLY_WAREHOUSE = "file:///parse-only"
STDERR = 2


class BuildFailedError(RuntimeError):
    pass


@dataclass(frozen=True)
class Paths:
    target_dir: Path
    log_dir: Path
    duckdb_file: Path

    @classmethod
    def under(cls, root: Path) -> Paths:
        return cls(target_dir=root, log_dir=root / "logs", duckdb_file=root / "lakehouse.duckdb")


def dbt(command: list[str], warehouse: str, paths: Paths, stdout: int | None = None) -> int:
    """Run one dbt command against ``warehouse`` and return its exit code."""
    env = {
        **os.environ,
        # Read by profiles.yml.
        "LAKEHOUSE_DUCKDB_ROOT": duckdb_path(warehouse),
        "LAKEHOUSE_DUCKDB_FILE": str(paths.duckdb_file),
        # The profile's plugin module lives in this repo, which is not an installed package.
        "PYTHONPATH": os.pathsep.join(filter(None, [str(REPO_DIR), os.getenv("PYTHONPATH")])),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    args = [
        *command,
        "--project-dir",
        str(DBT_DIR),
        "--profiles-dir",
        str(DBT_DIR),
        "--target-path",
        str(paths.target_dir),
        "--log-path",
        str(paths.log_dir),
    ]
    python = [sys.executable, "-c", DBT_CLI]
    completed = subprocess.run([*python, *args], env=env, stdout=stdout, check=False)  # noqa: S603
    return completed.returncode


def dbt_build(warehouse: str, paths: Paths, select: list[str] | None = None) -> None:
    """Build and test with dbt; raise if any model or test fails, so nothing gets published."""
    # A fresh file each run keeps bronze the only state (ADR-006).
    paths.duckdb_file.unlink(missing_ok=True)
    command = ["build", *(["--select", *select] if select else [])]
    code = dbt(command, warehouse, paths)
    if code != 0:
        raise BuildFailedError(f"dbt build exited with {code}; nothing was published")


def parse(paths: Paths) -> dict:
    """Compile the project without touching the warehouse and return the manifest.

    The profile needs a warehouse path to render, but parsing never opens it.
    """
    # To stderr: the MCP server parses while its stdout carries the protocol.
    code = dbt(["parse", "--quiet"], PARSE_ONLY_WAREHOUSE, paths, stdout=STDERR)
    if code != 0:
        raise BuildFailedError(f"dbt parse exited with {code}")
    return read_manifest(paths.target_dir)


def check_freshness(warehouse: str, paths: Paths) -> int:
    """dbt source freshness on bronze: 0 when every source is fresh or only warns."""
    return dbt(["source", "freshness"], warehouse, paths)


def run(
    warehouse: str,
    paths: Paths,
    select: list[str] | None = None,
    publish_tables: bool = True,
    pipelines_dir: Path | None = None,
) -> list:
    dbt_build(warehouse, paths, select)
    if not publish_tables:
        return []
    models = publishable_models(read_manifest(paths.target_dir))
    if select:
        # Publish only what this run built; other tables in the file are not fresh.
        built = set(read_selected(paths.target_dir))
        models = [model for model in models if model.name in built]
    return publish(paths.duckdb_file, warehouse, models, pipelines_dir)


def read_selected(target_dir: Path) -> list[str]:
    results = json.loads((target_dir / "run_results.json").read_text(encoding="utf-8"))
    return [
        result["unique_id"].split(".")[-1]
        for result in results["results"]
        if result["unique_id"].startswith("model.")
    ]


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--select", nargs="+", help="dbt selection, as for dbt build --select")
    parser.add_argument("--no-publish", action="store_true", help="build and test only")
    parser.add_argument("--freshness", action="store_true", help="only check source freshness")
    args = parser.parse_args()
    paths = Paths.under(DBT_DIR / "target")
    if args.freshness:
        sys.exit(check_freshness(warehouse_url(), paths))
    for info in run(
        warehouse_url(),
        paths,
        select=args.select,
        publish_tables=not args.no_publish,
    ):
        print(info, flush=True)


if __name__ == "__main__":
    main()
