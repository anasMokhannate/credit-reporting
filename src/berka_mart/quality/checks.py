"""Data quality checks, run with Great Expectations against the warehouse.

A Check ties one Great Expectations expectation to a rule of the catalogue
(DQ-B01, DQ-S07, ...) and to the rows it applies to, given as a SQL query.
A rule may need several checks on the same table (one per column, for example);
their outcomes are merged into one result per rule and table.

Two ways to write a check:

- Check(...): a built-in expectation applied to the rows returned by the query.
- violations(...): for rules Great Expectations has no expectation for. The
  query returns the offending rows, and the check passes when there are none.

All checks of a gate run in one Great Expectations checkpoint, which can also
produce the HTML report (Data Docs).
"""

import contextlib
import re
from dataclasses import dataclass
from pathlib import Path

import great_expectations as gx
import great_expectations.expectations as gxe
from great_expectations.data_context.types.base import ProgressBarsConfig
from great_expectations.expectations import Expectation

from berka_mart.common import db
from berka_mart.common.config import Settings

ERROR = "error"  # a failure stops the pipeline
WARN = "warn"  # a failure is recorded and reported


@dataclass(frozen=True)
class Check:
    rule_id: str
    table: str
    severity: str
    description: str
    query: str
    expectation: Expectation
    # Free text added to the stored result (a baseline, the numbers compared...).
    note: str = ""
    # Set by violations(): the query that counts the rows tested.
    total_query: str | None = None


def violations(
    rule_id: str,
    table: str,
    severity: str,
    description: str,
    query: str,
    total_query: str | None = None,
    note: str = "",
) -> Check:
    """A check whose query returns the rows that break the rule (none expected)."""
    return Check(
        rule_id,
        table,
        severity,
        description,
        query,
        gxe.ExpectTableRowCountToEqual(value=0),
        note,
        total_query or f"select count(*) from {table}",
    )


@dataclass(frozen=True)
class RuleResult:
    rule_id: str
    table: str
    severity: str
    description: str
    passed: bool
    failed_count: int
    total_count: int
    details: str


def _outcome(settings: Settings, check: Check, validation) -> tuple[bool, int, int, str]:
    """Reduce a Great Expectations result to (passed, failed, total, details)."""
    result = validation.result or {}
    raised = (validation.exception_info or {}).get("raised_exception")
    if raised or (not result and not validation.success):
        return False, 1, 1, f"check could not run: {validation.exception_info}"[:500]
    if check.total_query:
        # Violations check: the rows returned are the failures.
        failed = int(result.get("observed_value") or 0)
        total = next(iter(db.fetch_all(settings, check.total_query)[0].values()))
        return failed == 0, failed, int(total or 0), check.note
    if "unexpected_count" in result:
        # Row-level expectation: counts of rows tested and rows failing.
        return (
            bool(validation.success),
            int(result["unexpected_count"] or 0),
            int(result.get("element_count") or 0),
            check.note,
        )
    # Table-level expectation: a single observed value, pass or fail.
    details = f"observed: {result.get('observed_value')}"
    if check.note:
        details = f"{details}, {check.note}"
    return bool(validation.success), 0 if validation.success else 1, 1, details


def run_checks(
    settings: Settings, checks: list[Check], name: str = "checks", docs_dir: Path | None = None
) -> list[RuleResult]:
    """Run every check and return one merged result per (rule, table).

    When docs_dir is given, the Great Expectations HTML report is written there.
    """
    context = gx.get_context(mode="ephemeral")
    context.variables.progress_bars = ProgressBarsConfig(globally=False)
    datasource = context.data_sources.add_postgres(
        "warehouse", connection_string=settings.sqlalchemy_url
    )

    # One validation per check: the query (data asset) with its expectation (suite).
    definitions = []
    for i, check in enumerate(checks):
        label = re.sub(r"[^A-Za-z0-9_-]", "_", f"{check.rule_id}_{check.table}_{i + 1:02d}")
        asset = datasource.add_query_asset(name=label, query=check.query)
        check.expectation.meta = {
            "rule_id": check.rule_id,
            "table": check.table,
            "severity": check.severity,
            "rule": check.description,
        }
        suite = context.suites.add(
            gx.ExpectationSuite(name=label, expectations=[check.expectation])
        )
        definitions.append(
            context.validation_definitions.add(
                gx.ValidationDefinition(
                    name=label,
                    data=asset.add_batch_definition_whole_table("all_rows"),
                    suite=suite,
                )
            )
        )

    checkpoint = context.checkpoints.add(
        gx.Checkpoint(name=name, validation_definitions=definitions)
    )
    by_suite = {r.suite_name: r for r in checkpoint.run().run_results.values()}

    if docs_dir is not None:
        # The report is a convenience: a failure to write it must not fail the gate.
        try:
            site = dict(context.variables.data_docs_sites["local_site"])
            site["show_how_to_buttons"] = False
            site["store_backend"] = {
                "class_name": "TupleFilesystemStoreBackend",
                "base_directory": str(docs_dir.resolve()),
            }
            context.update_data_docs_site("local_site", site)
            context.build_data_docs()
            # Reports are written by the pipeline's container user and by local
            # runs; open permissions let either add to or delete a run's folder.
            folders = [p for p in docs_dir.rglob("*") if p.is_dir()]
            for folder in (docs_dir.parent, docs_dir, *folders):
                with contextlib.suppress(OSError):
                    folder.chmod(0o777)
            print(f"Great Expectations report: {docs_dir.resolve() / 'index.html'}")
        except Exception as error:  # noqa: BLE001
            print(f"Great Expectations report not written: {error}")

    merged: dict[tuple[str, str], RuleResult] = {}
    for check, definition in zip(checks, definitions, strict=True):
        validation = by_suite[definition.suite.name].results[0]
        passed, failed, total, details = _outcome(settings, check, validation)

        key = (check.rule_id, check.table)
        previous = merged.get(key)
        if previous is None:
            merged[key] = RuleResult(
                check.rule_id,
                check.table,
                check.severity,
                check.description,
                passed,
                failed,
                total,
                details,
            )
        else:
            merged[key] = RuleResult(
                check.rule_id,
                check.table,
                check.severity,
                check.description,
                previous.passed and passed,
                previous.failed_count + failed,
                max(previous.total_count, total),
                "; ".join(dict.fromkeys(d for d in (previous.details, details) if d)),
            )
    return list(merged.values())
