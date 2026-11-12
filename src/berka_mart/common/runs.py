"""Run identifiers.

One pipeline run has one run id. It is stamped on every Bronze row as _batch_id
and on every data quality result as run_id, which ties results to the data they
were computed on.
"""

import argparse
import re
from datetime import UTC, datetime

# Run ids are embedded in SQL text handed to Great Expectations, so they are
# restricted to a safe character set (it covers Airflow's run ids).
_RUN_ID_PATTERN = re.compile(r"^[A-Za-z0-9_.:+\-]{1,200}$")


def new_run_id() -> str:
    return datetime.now(UTC).strftime("manual_%Y%m%dT%H%M%S")


def validate_run_id(run_id: str) -> str:
    if not _RUN_ID_PATTERN.match(run_id):
        raise ValueError(f"Invalid run id {run_id!r}: allowed characters are A-Z a-z 0-9 _ . : + -")
    return run_id


def parse_run_id(description: str, generate: bool = True) -> str | None:
    """Command-line entry point shared by the jobs: --run-id.

    When the option is absent, a new id is generated (jobs that start a run) or
    None is returned (jobs that work on an existing batch and pick the latest).
    """
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--run-id", default=None, help="pipeline run id")
    args = parser.parse_args()
    if args.run_id is None and not generate:
        return None
    return validate_run_id(args.run_id or new_run_id())
