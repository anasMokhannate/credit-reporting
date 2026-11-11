"""Data quality checks, run with Great Expectations against the warehouse.

A Check ties one Great Expectations expectation to a rule of the catalogue
(DQ-B01, DQ-S07, ...) and to the rows it applies to, given as a SQL query.
A rule may need several checks on the same table (one per column, for example);
their outcomes are merged into one result per rule and table.
"""

from dataclasses import dataclass

import great_expectations as gx
from great_expectations.data_context.types.base import ProgressBarsConfig
from great_expectations.expectations import Expectation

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


def _outcome(validation) -> tuple[bool, int, int, str]:
    """Reduce a Great Expectations result to (passed, failed, total, details)."""
    result = validation.result or {}
    raised = (validation.exception_info or {}).get("raised_exception")
    if raised:
        message = (validation.exception_info or {}).get("exception_message", "")
        return False, 1, 1, f"check could not run: {message}"[:500]
    if "unexpected_count" in result:
        # Row-level expectation: counts of rows tested and rows failing.
        return (
            bool(validation.success),
            int(result["unexpected_count"] or 0),
            int(result.get("element_count") or 0),
            "",
        )
    # Table-level expectation: a single observed value, pass or fail.
    observed = result.get("observed_value")
    return bool(validation.success), 0 if validation.success else 1, 1, f"observed: {observed}"


def run_checks(settings: Settings, checks: list[Check]) -> list[RuleResult]:
    """Run every check and return one merged result per (rule, table)."""
    context = gx.get_context(mode="ephemeral")
    context.variables.progress_bars = ProgressBarsConfig(globally=False)
    datasource = context.data_sources.add_postgres(
        "warehouse", connection_string=settings.sqlalchemy_url
    )

    merged: dict[tuple[str, str], RuleResult] = {}
    for i, check in enumerate(checks):
        asset = datasource.add_query_asset(name=f"check_{i}", query=check.query)
        batch = asset.add_batch_definition_whole_table("all").get_batch()
        passed, failed, total, details = _outcome(batch.validate(check.expectation))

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
                "; ".join(d for d in (previous.details, details) if d),
            )
    return list(merged.values())
