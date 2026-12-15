"""Fill the dashboard with the recorded test fixtures, without any cloud access.

    uv run python -m scripts.sample_dashboard_data

The numbers are real but cover only the few months and days in tests/fixtures.
"""

import tempfile
from pathlib import Path

from semantic.export import EXPORT_DIR, export
from tests.test_transform import load_bronze
from transform.build import Paths, run


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="dashboard-sample-") as directory:
        root = Path(directory)
        warehouse = (root / "warehouse").as_uri()
        load_bronze(warehouse, root / "dlt")
        paths = Paths.under(root / "dbt")
        run(warehouse, paths, publish_tables=False)
        print(export(paths, EXPORT_DIR))


if __name__ == "__main__":
    main()
