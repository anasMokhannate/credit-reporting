"""dq.dq_results: one row per rule, table and run. The single store of DQ outcomes."""

import re
import sys
from datetime import UTC, datetime

from berka_mart.common import db
from berka_mart.common.config import Settings
from berka_mart.quality.checks import ERROR, Check, RuleResult, run_checks

RESULTS_TABLE = "dq.dq_results"

_DDL = f"""
create table if not exists {RESULTS_TABLE} (
    run_id       text        not null,
    gate         text        not null,
    rule_id      text        not null,
    layer        text        not null,
    table_name   text        not null,
    severity     text        not null check (severity in ('error', 'warn')),
    status       text        not null check (status in ('pass', 'fail')),
    failed_count bigint      not null,
    total_count  bigint      not null,
    description  text        not null,
    details      text,
    run_ts       timestamptz not null,
    primary key (run_id, rule_id, table_name)
)
"""


def write_results(
    settings: Settings, run_id: str, gate: str, layer: str, results: list[RuleResult]
) -> None:
    run_ts = datetime.now(UTC)
    db.execute(settings, [_DDL])
    with db.connect(settings) as conn, conn.cursor() as cur:
        # Re-running a gate for the same run replaces its previous results.
        cur.execute(f"delete from {RESULTS_TABLE} where run_id = %s and gate = %s", (run_id, gate))
        cur.executemany(
            f"""
            insert into {RESULTS_TABLE}
                (run_id, gate, rule_id, layer, table_name, severity, status,
                 failed_count, total_count, description, details, run_ts)
            values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            [
                (
                    run_id,
                    gate,
                    r.rule_id,
                    layer,
                    r.table,
                    r.severity,
                    "pass" if r.passed else "fail",
                    r.failed_count,
                    r.total_count,
                    r.description,
                    r.details or None,
                    run_ts,
                )
                for r in results
            ],
        )


def run_gate(settings: Settings, run_id: str, gate: str, layer: str, checks: list[Check]) -> int:
    """Run a gate, persist its results, print a summary.

    Returns the process exit code: 1 when an error-level rule failed (which stops
    the pipeline), 0 otherwise. Warn-level failures are recorded but do not block.
    """
    # One report folder per run and gate; ":" and "+" are awkward in file paths.
    docs_dir = settings.dq_reports_dir / re.sub(r"[^A-Za-z0-9_.-]", "_", run_id) / gate
    results = run_checks(settings, checks, name=gate, docs_dir=docs_dir)
    write_results(settings, run_id, gate, layer, results)

    print(f"{gate} ({layer}), run {run_id}")
    for r in sorted(results, key=lambda r: (r.rule_id, r.table)):
        status = "pass" if r.passed else "FAIL"
        counts = f"{r.failed_count}/{r.total_count} failed"
        print(f"  {r.rule_id}  {r.table:<24} {r.severity:<5} {status}  {counts}  {r.details}")

    failed = [r for r in results if not r.passed]
    blocking = [r for r in failed if r.severity == ERROR]
    print(
        f"{len(results) - len(failed)} passed, {len(failed)} failed "
        f"({len(blocking)} error-level, {len(failed) - len(blocking)} warn-level)"
    )
    if blocking:
        print(f"{gate} FAILED: the pipeline stops here", file=sys.stderr)
        return 1
    return 0
