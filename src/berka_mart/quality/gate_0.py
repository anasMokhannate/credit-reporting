"""Gate 0: controls on the Bronze load (rules DQ-B01 to DQ-B03).

Run with: python -m berka_mart.quality.gate_0 --run-id ID

DQ-B01  Rows loaded in the batch equal the rows counted in the source file.
DQ-B02  The header of every source file matches the expected column list.
DQ-B03  The audit columns are populated on every row of the batch.
"""

import sys

import great_expectations.expectations as gxe

from berka_mart.bronze.sources import AUDIT_COLUMNS, MANIFEST_TABLE, SOURCES
from berka_mart.common import db
from berka_mart.common.config import Settings, load_settings
from berka_mart.common.runs import parse_run_id
from berka_mart.quality.checks import ERROR, Check
from berka_mart.quality.results import run_gate


def build_checks(settings: Settings, batch_id: str) -> list[Check]:
    # batch_id has been validated by parse_run_id, so it is safe inside SQL text.
    manifest = {
        row["table_name"]: row
        for row in db.fetch_all(
            settings,
            f"select table_name, file_rows from {MANIFEST_TABLE} where batch_id = %s",
            (batch_id,),
        )
    }
    manifest_query = f"select * from {MANIFEST_TABLE} where batch_id = '{batch_id}'"

    checks = [
        Check(
            "DQ-B02",
            MANIFEST_TABLE,
            ERROR,
            "Every expected source file is registered for the batch",
            manifest_query,
            gxe.ExpectTableRowCountToEqual(value=len(SOURCES)),
        ),
        Check(
            "DQ-B02",
            MANIFEST_TABLE,
            ERROR,
            "File headers match the expected column list",
            manifest_query,
            gxe.ExpectColumnPairValuesToBeEqual(
                column_A="file_header", column_B="expected_header", ignore_row_if="neither"
            ),
        ),
    ]
    for source in SOURCES:
        batch_query = f"select * from {source.table} where _batch_id = '{batch_id}'"
        # A file that is missing or was never registered has no row count: the
        # expected value is then -1, which no table can match, so the rule fails.
        file_rows = (manifest.get(source.table) or {}).get("file_rows")
        checks.append(
            Check(
                "DQ-B01",
                source.table,
                ERROR,
                "Row count of the batch equals the source file row count",
                batch_query,
                gxe.ExpectTableRowCountToEqual(value=-1 if file_rows is None else file_rows),
            )
        )
        for column in AUDIT_COLUMNS:
            checks.append(
                Check(
                    "DQ-B03",
                    source.table,
                    ERROR,
                    "Audit columns populated on every row",
                    batch_query,
                    gxe.ExpectColumnValuesToNotBeNull(column=column),
                )
            )
    return checks


def main() -> int:
    run_id = parse_run_id("Gate 0: data quality controls on the Bronze load")
    settings = load_settings()
    return run_gate(settings, run_id, "gate_0", "bronze", build_checks(settings, run_id))


if __name__ == "__main__":
    sys.exit(main())
