"""Report views build: (re)creates the views of the `reports` schema.

Run with: python -m berka_mart.marts.build

Views hold no data of their own: they are saved queries over Gold, so they always
show the current content of Gold. This job only needs to run when a view
definition changes, but running it on every pipeline run keeps things simple.
"""

from berka_mart.common import db
from berka_mart.common.config import load_settings
from berka_mart.common.runs import parse_run_id
from berka_mart.marts.views import VIEWS


def main() -> None:
    parse_run_id("Create the report views", generate=False)
    settings = load_settings()
    with db.connect(settings) as conn, conn.cursor() as cur:
        # Dropped in reverse order because a view may read the ones before it.
        for name in reversed(VIEWS):
            cur.execute(f"drop view if exists {name} cascade")
        for name, query in VIEWS.items():
            cur.execute(f"create view {name} as {query}")
            print(f"  {name}: created")
    print(f"Report views finished: {len(VIEWS)} views")


if __name__ == "__main__":
    main()
