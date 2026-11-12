"""Gate 1: controls on the Silver layer (rules DQ-S01 to DQ-S19).

Run with: python -m berka_mart.quality.gate_1 [--run-id ID]

Error-level rules stop the pipeline; warn-level rules are recorded only.

DQ-S01  error  Mandatory loan fields are filled.
DQ-S02  error  Primary keys are unique.
DQ-S03  error  loan.status and loan.duration take known values.
DQ-S04  error  Event dates are present and fall between 1993 and 1998.
DQ-S05  warn   Transaction amounts are not negative; transaction types are known.
DQ-S06  error  Foreign keys resolve.
DQ-S07  error  Bronze rows of the batch = Silver rows + rejected rows, per table.
DQ-S08  warn   birth_number decodes to a date; borrowers are 18 to 100 at the loan date.
DQ-S09  warn   Share of empty values in four transaction columns stays near the baseline.
DQ-S10  error  Every account has exactly one owner.
DQ-S11  warn   District rows with unknown ('?') 1995 figures: at most the one known row.
DQ-S12  warn   Finished/running status is consistent with loan date plus duration.
DQ-S13  warn   loan.amount = duration x payments, within 1 CZK.
DQ-S14  warn   A loan is not granted before its account is opened.
DQ-S15  warn   A card is not issued before its account is opened.
DQ-S16  error  disp.type, card.type and account.frequency take known values.
DQ-S17  error  Every code has a translation in the reference data.
DQ-S18  error  No blank strings remain in text columns.
DQ-S19  warn   Loans have matched repayments and a matching standing order.
"""

import sys

import great_expectations.expectations as gxe

from berka_mart.bronze.batches import resolve_batch
from berka_mart.common import db
from berka_mart.common.config import Settings, load_settings
from berka_mart.common.runs import parse_run_id
from berka_mart.quality.checks import ERROR, WARN, Check, violations
from berka_mart.quality.results import run_gate
from berka_mart.silver.model import (
    CODE,
    CODE_MAPPING_TABLE,
    DATE,
    REJECTED_TABLE,
    REPAYMENT_TABLE,
    build_tables,
)
from berka_mart.silver.transform import EVENT_DATE_MAX, EVENT_DATE_MIN, MATCH_TOLERANCE

# Share of empty values (percent) measured by the profiling, after blanks are
# turned into NULL. DQ-S09 warns when a column moves more than 2 points away.
NULL_RATE_BASELINE = {
    "operation": 17.34,
    "k_symbol": 50.68,
    "bank": 74.11,
    "counterparty_account": 72.04,
}
NULL_RATE_TOLERANCE = 2.0
# DQ-S19: minimum share of loans (percent) with at least one matched repayment.
MATCHED_LOANS_THRESHOLD = 95.0
# The bank assessed loan statuses around this date.
STATUS_DATE = "1999-01-01"

LOAN = "silver.loan"
TRANS = "silver.trans"


def _count(settings: Settings, query: str, params: tuple = ()) -> int:
    return int(next(iter(db.fetch_all(settings, query, params)[0].values())))


def build_checks(settings: Settings, batch_id: str) -> list[Check]:
    tables = {t.name: t for t in build_tables(settings.reference_dir)}
    checks: list[Check] = []

    def rows(table: str) -> str:
        return f"select * from {table}"

    # DQ-S01
    for column in (
        "loan_id",
        "account_id",
        "loan_date",
        "amount",
        "duration",
        "payments",
        "status",
    ):
        checks.append(
            Check(
                "DQ-S01",
                LOAN,
                ERROR,
                "Mandatory loan fields are not null",
                rows(LOAN),
                gxe.ExpectColumnValuesToNotBeNull(column=column),
            )
        )

    # DQ-S02
    for t in tables.values():
        checks.append(
            Check(
                "DQ-S02",
                t.table,
                ERROR,
                "Primary key is unique",
                rows(t.table),
                gxe.ExpectColumnValuesToBeUnique(column=t.key),
            )
        )

    # DQ-S03
    checks += [
        Check(
            "DQ-S03",
            LOAN,
            ERROR,
            "loan.status in (A, B, C, D) and duration in (12, 24, 36, 48, 60)",
            rows(LOAN),
            expectation,
        )
        for expectation in (
            gxe.ExpectColumnValuesToBeInSet(column="status", value_set=["A", "B", "C", "D"]),
            gxe.ExpectColumnValuesToBeInSet(column="duration", value_set=[12, 24, 36, 48, 60]),
        )
    ]

    # DQ-S04
    for t in tables.values():
        for c in t.columns:
            if c.kind == DATE:
                checks.append(
                    violations(
                        "DQ-S04",
                        t.table,
                        ERROR,
                        "Event dates are present and within 1993-01-01 to 1998-12-31",
                        f"select * from {t.table} where {c.name} is null "
                        f"or {c.name} not between '{EVENT_DATE_MIN}' and '{EVENT_DATE_MAX}'",
                    )
                )

    # DQ-S05
    checks += [
        Check(
            "DQ-S05",
            TRANS,
            WARN,
            "trans.amount is not negative and trans.type is a known type",
            rows(TRANS),
            expectation,
        )
        for expectation in (
            gxe.ExpectColumnValuesToBeBetween(column="amount", min_value=0),
            gxe.ExpectColumnValuesToBeInSet(
                column="trans_type", value_set=["PRIJEM", "VYDAJ", "VYBER"]
            ),
        )
    ]

    # DQ-S06
    for t in tables.values():
        for fk in t.foreign_keys:
            parent = tables[fk.parent]
            checks.append(
                violations(
                    "DQ-S06",
                    t.table,
                    ERROR,
                    "Foreign keys resolve to an existing row",
                    f"select c.* from {t.table} c left join {parent.table} p "
                    f"on p.{fk.parent_key} = c.{fk.column} where p.{fk.parent_key} is null",
                )
            )

    # DQ-S07
    for t in tables.values():
        bronze = _count(
            settings, f"select count(*) from {t.source.table} where _batch_id = %s", (batch_id,)
        )
        rejected = _count(
            settings,
            f"select count(*) from {REJECTED_TABLE} where table_name = %s and _batch_id = %s",
            (t.table, batch_id),
        )
        checks.append(
            Check(
                "DQ-S07",
                t.table,
                ERROR,
                "Bronze rows of the batch = Silver rows + rejected rows",
                f"select * from {t.table} where _batch_id = '{batch_id}'",
                gxe.ExpectTableRowCountToEqual(value=bronze - rejected),
                note=f"bronze: {bronze}, rejected: {rejected}",
            )
        )

    # DQ-S08
    checks += [
        Check(
            "DQ-S08",
            "silver.client",
            WARN,
            "birth_number decodes to a valid date",
            rows("silver.client"),
            gxe.ExpectColumnValuesToNotBeNull(column="birth_date"),
        ),
        violations(
            "DQ-S08",
            LOAN,
            WARN,
            "Borrower is between 18 and 100 years old at the loan date",
            f"""
            select l.loan_id, c.birth_date, l.loan_date
            from {LOAN} l
            join silver.disp d on d.account_id = l.account_id and d.disp_type = 'OWNER'
            join silver.client c on c.client_id = d.client_id
            where c.birth_date is null
               or l.loan_date < c.birth_date + interval '18 years'
               or l.loan_date >= c.birth_date + interval '101 years'
            """,
        ),
    ]

    # DQ-S09
    for column, baseline in NULL_RATE_BASELINE.items():
        checks.append(
            Check(
                "DQ-S09",
                TRANS,
                WARN,
                "Share of empty values stays within 2 points of the profiled baseline",
                f"select round(100.0 * count(*) filter (where {column} is null) "
                f"/ nullif(count(*), 0), 2) as null_pct from {TRANS}",
                gxe.ExpectColumnValuesToBeBetween(
                    column="null_pct",
                    min_value=baseline - NULL_RATE_TOLERANCE,
                    max_value=baseline + NULL_RATE_TOLERANCE,
                ),
                note=f"{column} baseline {baseline}%",
            )
        )

    checks += [
        # DQ-S10
        violations(
            "DQ-S10",
            "silver.account",
            ERROR,
            "Exactly one OWNER disposition per account",
            """
            select a.account_id
            from silver.account a
            left join silver.disp d on d.account_id = a.account_id and d.disp_type = 'OWNER'
            group by a.account_id
            having count(d.disp_id) <> 1
            """,
        ),
        # DQ-S11
        Check(
            "DQ-S11",
            "silver.district",
            WARN,
            "District rows with unknown 1995 unemployment or crime figures (one known)",
            "select * from silver.district "
            "where unemployment_rate_1995 is null or crimes_1995 is null",
            gxe.ExpectTableRowCountToBeBetween(min_value=0, max_value=1),
            note="'?' in the source is stored as NULL, not replaced by an estimate",
        ),
        # DQ-S12
        violations(
            "DQ-S12",
            LOAN,
            WARN,
            "Status finished (A, B) or running (C, D) agrees with loan date + duration",
            f"""
            select * from {LOAN}
            where (status in ('A', 'B'))
               <> (loan_date + make_interval(months => duration) < date '{STATUS_DATE}')
            """,
            note=f"finished means loan date + duration before {STATUS_DATE}",
        ),
        # DQ-S13
        violations(
            "DQ-S13",
            LOAN,
            WARN,
            "loan.amount equals duration x payments, within 1 CZK",
            f"select * from {LOAN} where abs(amount - duration * payments) > 1",
        ),
        # DQ-S14
        violations(
            "DQ-S14",
            LOAN,
            WARN,
            "Loan date is on or after the account opening date",
            f"""
            select l.* from {LOAN} l
            join silver.account a on a.account_id = l.account_id
            where l.loan_date < a.opening_date
            """,
        ),
        # DQ-S15
        violations(
            "DQ-S15",
            "silver.card",
            WARN,
            "Card issue date is on or after the account opening date",
            """
            select c.* from silver.card c
            join silver.disp d on d.disp_id = c.disp_id
            join silver.account a on a.account_id = d.account_id
            where c.issued_date < a.opening_date
            """,
        ),
    ]

    # DQ-S16
    for table, column, values in (
        ("silver.disp", "disp_type", ["OWNER", "DISPONENT"]),
        ("silver.card", "card_type", ["junior", "classic", "gold"]),
        (
            "silver.account",
            "frequency",
            ["POPLATEK MESICNE", "POPLATEK TYDNE", "POPLATEK PO OBRATU"],
        ),
    ):
        checks.append(
            Check(
                "DQ-S16",
                table,
                ERROR,
                "Type and frequency codes take known values",
                rows(table),
                gxe.ExpectColumnValuesToBeInSet(column=column, value_set=values),
            )
        )

    # DQ-S17 and DQ-S18
    for t in tables.values():
        for c in t.columns:
            if c.kind == CODE:
                checks.append(
                    violations(
                        "DQ-S17",
                        t.table,
                        ERROR,
                        "Every code value has a translation in the reference data",
                        f"""
                        select s.* from {t.table} s
                        where s.{c.name} is not null
                          and (s.{c.name}_label is null or not exists (
                                select 1 from {CODE_MAPPING_TABLE} m
                                where m.field = '{c.code_field}' and m.code = s.{c.name}))
                        """,
                    )
                )
        blank = " or ".join(f"btrim({name}) = ''" for name in t.text_columns)
        if blank:
            checks.append(
                violations(
                    "DQ-S18",
                    t.table,
                    ERROR,
                    "No blank strings remain in text columns",
                    f"select * from {t.table} where {blank}",
                )
            )

    # DQ-S19
    checks += [
        Check(
            "DQ-S19",
            REPAYMENT_TABLE,
            WARN,
            f"At least {MATCHED_LOANS_THRESHOLD:.0f}% of loans have matched repayments",
            f"""
            select round(100.0 * count(*) filter (where exists (
                       select 1 from {REPAYMENT_TABLE} r
                       where r.loan_id = l.loan_id and r.is_matched))
                   / nullif(count(*), 0), 2) as matched_pct
            from {LOAN} l
            """,
            gxe.ExpectColumnValuesToBeBetween(
                column="matched_pct", min_value=MATCHED_LOANS_THRESHOLD, max_value=100
            ),
            note=f"threshold {MATCHED_LOANS_THRESHOLD}% of loans",
        ),
        violations(
            "DQ-S19",
            LOAN,
            WARN,
            "Each loan has a loan-payment standing order equal to its installment",
            f"""
            select l.* from {LOAN} l
            where not exists (
                select 1 from silver.orders o
                where o.account_id = l.account_id and o.k_symbol = 'UVER'
                  and abs(o.amount - l.payments) <= {MATCH_TOLERANCE})
            """,
        ),
    ]
    return checks


def main() -> int:
    run_id = parse_run_id("Gate 1: data quality controls on the Silver layer", generate=False)
    settings = load_settings()
    batch_id = resolve_batch(settings, run_id)
    return run_gate(settings, batch_id, "gate_1", "silver", build_checks(settings, batch_id))


if __name__ == "__main__":
    sys.exit(main())
