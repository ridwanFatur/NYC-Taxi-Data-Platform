"""Import the dashboard bundle so that re-runs update everything in place.

`superset import-dashboards` only overwrites the dashboard itself: charts and
datasets that already exist are left untouched, so changes to them in
build_dashboard_bundle.py would never reach a running Superset. This imports
datasets and charts with overwrite=True first, then the dashboard.

    python import_bundle.py --path bundle.zip --username admin
"""

from __future__ import annotations

import argparse
from zipfile import ZipFile

import yaml

from superset.app import create_app

app = create_app()

# pylint: disable=wrong-import-position
with app.app_context():
    from superset import security_manager
    from superset.commands.chart.importers.v1 import ImportChartsCommand
    from superset.commands.dashboard.importers.v1 import ImportDashboardsCommand
    from superset.commands.dataset.importers.v1 import ImportDatasetsCommand
    from superset.commands.importers.v1.utils import get_contents_from_bundle
    from superset.utils.core import override_user


def as_type(contents: dict[str, str], model_type: str) -> dict[str, str]:
    """Same bundle with metadata.yaml stating the model type each command validates."""
    metadata = yaml.safe_load(contents["metadata.yaml"])
    return {**contents, "metadata.yaml": yaml.safe_dump({**metadata, "type": model_type})}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--path", required=True)
    parser.add_argument("--username", required=True)
    args = parser.parse_args()

    with app.app_context(), ZipFile(args.path) as bundle:
        contents = get_contents_from_bundle(bundle)
        with override_user(security_manager.find_user(username=args.username)):
            ImportDatasetsCommand(as_type(contents, "SqlaTable"), overwrite=True).run()
            ImportChartsCommand(as_type(contents, "Slice"), overwrite=True).run()
            ImportDashboardsCommand(as_type(contents, "Dashboard"), overwrite=True).run()
    print(f"imported {args.path}")


if __name__ == "__main__":
    main()
