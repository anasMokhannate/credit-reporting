"""The Gold tables: a star schema built from Silver.

Dimensions describe things (a loan, a customer, a date); facts record what
happened or what was measured (a transaction, the state of a loan at a
month-end). Facts point to dimensions through keys.

The main table is gold.fact_loan_snapshot: one row per loan and month-end, with
the balance, the arrears and the delinquency derived for that date.
"""

import csv
from datetime import date
from pathlib import Path

# First and last day covered by the data. The cut-off is the last reporting date.
DATA_START = date(1993, 1, 1)
CUTOFF = date(1998, 12, 31)
# Loan payments are collected on this day of the month.
DUE_DAY = 12
# A payment within this amount (CZK) of the installment counts as the installment,
# so the same amount per installment due is ignored when measuring arrears.
ARREARS_TOLERANCE = 1
# Derived default: this many days past due or more.
DEFAULT_DPD = 90

AGE_BANDS = ("Under 30", "30-44", "45-59", "60+", "Unknown")
DURATIONS = (12, 24, 36, 48, 60)
BUCKETS = ("Current", "1-29", "30-59", "60-89", "90+")

AMOUNT_BAND_TABLE = "ref.amount_band"


def read_amount_bands(reference_dir: Path) -> list[dict]:
    """Amount bands (quartiles of loan.amount, fixed once), smallest first."""
    with open(reference_dir / "amount_bands.csv", newline="", encoding="utf-8") as f:
        return [
            {
                "band_order": int(row["band_order"]),
                "amount_band": row["amount_band"],
                "upper_bound": int(row["upper_bound"]) if row["upper_bound"] else None,
            }
            for row in csv.DictReader(f)
        ]


def duration_band(months: int) -> str:
    return f"{months} months"


def segments(amount_bands: list[dict]) -> list[tuple[int, str, str, str]]:
    """Every combination of age band, amount band and duration, with a fixed key."""
    rows = []
    for age in AGE_BANDS:
        for band in amount_bands:
            for months in DURATIONS:
                rows.append((len(rows) + 1, age, band["amount_band"], duration_band(months)))
    return rows


AMOUNT_BAND_DDL = f"""
create table if not exists {AMOUNT_BAND_TABLE} (
    band_order  integer primary key,
    amount_band text    not null,
    upper_bound integer
)
"""

# Table name -> create statement, dimensions first.
DDL = {
    "gold.dim_date": """
        create table if not exists gold.dim_date (
            date_key          integer primary key,
            date              date    not null,
            year              integer not null,
            quarter           integer not null,
            month             integer not null,
            year_month        text    not null,
            month_end         date    not null,
            is_month_end      boolean not null,
            is_complete_month boolean not null
        )""",
    "gold.dim_geography": """
        create table if not exists gold.dim_geography (
            district_id            integer primary key,
            district_name          text    not null,
            region                 text    not null,
            inhabitants            integer,
            cities                 integer,
            urban_ratio            numeric(14,2),
            average_salary         integer,
            unemployment_rate_1995 numeric(14,2),
            unemployment_rate_1996 numeric(14,2),
            entrepreneurs_per_1000 integer,
            crimes_1995            integer,
            crimes_1996            integer,
            _batch_id              text    not null
        )""",
    "gold.dim_customer": """
        create table if not exists gold.dim_customer (
            client_id   integer primary key,
            gender      text,
            birth_date  date,
            district_id integer not null,
            _batch_id   text    not null
        )""",
    "gold.dim_account": """
        create table if not exists gold.dim_account (
            account_id         integer primary key,
            frequency          text    not null,
            frequency_label    text,
            opening_date       date    not null,
            branch_district_id integer not null,
            owner_client_id    integer,
            _batch_id          text    not null
        )""",
    "gold.dim_segment": """
        create table if not exists gold.dim_segment (
            segment_key   integer primary key,
            age_band      text not null,
            amount_band   text not null,
            duration_band text not null
        )""",
    "gold.dim_loan": """
        create table if not exists gold.dim_loan (
            loan_id                integer primary key,
            account_id             integer       not null,
            client_id              integer,
            district_id            integer,
            branch_district_id     integer,
            segment_key            integer,
            loan_date              date          not null,
            origination_month_end  date          not null,
            vintage_year           integer       not null,
            amount                 numeric(14,2) not null,
            duration               integer       not null,
            payments               numeric(14,2) not null,
            first_due_date         date          not null,
            last_due_date          date          not null,
            status                 text          not null,
            status_label           text,
            default_flag_official  boolean       not null,
            age_at_origination     integer,
            age_band               text          not null,
            amount_band            text          not null,
            duration_band          text          not null,
            matched_payments       integer       not null,
            matched_amount         numeric(14,2) not null,
            repayment_match_status text          not null,
            _batch_id              text          not null
        )""",
    "gold.fact_loan_snapshot": """
        create table if not exists gold.fact_loan_snapshot (
            loan_id                 integer       not null,
            snapshot_date           date          not null,
            date_key                integer       not null,
            account_id              integer       not null,
            client_id               integer,
            district_id             integer,
            segment_key             integer,
            loan_amount             numeric(14,2) not null,
            outstanding_balance     numeric(14,2) not null,
            expected_paid           numeric(14,2) not null,
            actual_paid             numeric(14,2) not null,
            paid_in_month           numeric(14,2) not null,
            arrears_amount          numeric(14,2) not null,
            installments_due        integer       not null,
            installments_in_arrears integer       not null,
            dpd_derived             integer       not null,
            delinquency_bucket      text          not null,
            stage                   integer       not null,
            default_flag_derived    boolean       not null,
            default_flag_official   boolean       not null,
            months_on_book          integer       not null,
            months_remaining        integer       not null,
            is_active               boolean       not null,
            is_last_snapshot        boolean       not null,
            _batch_id               text          not null,
            primary key (loan_id, snapshot_date)
        )""",
    "gold.fact_transaction": """
        create table if not exists gold.fact_transaction (
            trans_id             integer primary key,
            account_id           integer       not null,
            date_key             integer       not null,
            trans_date           date          not null,
            trans_type           text          not null,
            trans_type_label     text,
            direction            text,
            operation            text,
            operation_label      text,
            k_symbol             text,
            k_symbol_label       text,
            amount               numeric(14,2) not null,
            signed_amount        numeric(14,2),
            balance_after        numeric(14,2) not null,
            is_loan_repayment    boolean       not null,
            matched_loan_id      integer,
            _batch_id            text          not null
        )""",
    "gold.fact_account_month": """
        create table if not exists gold.fact_account_month (
            account_id             integer       not null,
            month_end              date          not null,
            date_key               integer       not null,
            opening_balance        numeric(14,2) not null,
            inflow                 numeric(14,2) not null,
            outflow                numeric(14,2) not null,
            closing_balance        numeric(14,2) not null,
            source_closing_balance numeric(14,2),
            transaction_count      integer       not null,
            statement_fees_missing boolean       not null,
            _batch_id              text          not null,
            primary key (account_id, month_end)
        )""",
}
