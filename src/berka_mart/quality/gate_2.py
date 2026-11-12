"""Gate 2: controls on the Gold layer (rules DQ-G01 to DQ-G13).

Run with: python -m berka_mart.quality.gate_2 [--run-id ID]

Most rules here are reconciliations: a figure in Gold is recomputed another way,
from Silver, and the two must agree.

DQ-G01  error  The snapshot covers every Silver loan, with the same total amount.
DQ-G02  error  Paid amount at a loan's last snapshot = its matched repayments in Silver.
DQ-G03  error  Outstanding balance = amount - paid (zero within the payoff tolerance).
DQ-G04  warn   Day by day, previous balance + movements = recorded balance.
DQ-G05  error  Every key in a fact exists in its dimension.
DQ-G06  warn   Derived default agrees with the bank's status for at least 95% of loans.
DQ-G07  error  One snapshot row per loan and month, no gap, from origination to the end.
DQ-G08  error  Segment exposures add up to the total; NPL ratio is between 0 and 1.
DQ-G09  error  Snapshots are month-ends of complete months, up to the cut-off.
DQ-G10  warn   Loans the bank marks as paid (A) have no balance at their last snapshot.
DQ-G11  error  Stage, delinquency bucket and default flag agree with days past due.
DQ-G12  error  Account months: opening + in - out = closing, and flows equal the transactions.
DQ-G13  warn   A loan has no more matched payments than its number of installments.
"""

import sys

import great_expectations.expectations as gxe

from berka_mart.common import db
from berka_mart.common.config import Settings, load_settings
from berka_mart.common.runs import parse_run_id
from berka_mart.gold.build import silver_batch
from berka_mart.gold.model import ARREARS_TOLERANCE, CUTOFF, DEFAULT_DPD
from berka_mart.quality.checks import ERROR, WARN, Check, violations
from berka_mart.quality.results import run_gate

# DQ-G06: minimum share of loans (percent) where the two default flags agree.
AGREEMENT_THRESHOLD = 95.0
# DQ-G04: rounding allowed per transaction of the day (CZK).
BALANCE_TOLERANCE = 0.10

SNAPSHOT = "gold.fact_loan_snapshot"
TRANSACTION = "gold.fact_transaction"
ACCOUNT_MONTH = "gold.fact_account_month"

# Fact table -> (key column, dimension table, dimension key).
FOREIGN_KEYS = {
    SNAPSHOT: (
        ("loan_id", "gold.dim_loan", "loan_id"),
        ("date_key", "gold.dim_date", "date_key"),
        ("account_id", "gold.dim_account", "account_id"),
        ("client_id", "gold.dim_customer", "client_id"),
        ("district_id", "gold.dim_geography", "district_id"),
        ("segment_key", "gold.dim_segment", "segment_key"),
    ),
    TRANSACTION: (
        ("account_id", "gold.dim_account", "account_id"),
        ("date_key", "gold.dim_date", "date_key"),
    ),
    ACCOUNT_MONTH: (
        ("account_id", "gold.dim_account", "account_id"),
        ("date_key", "gold.dim_date", "date_key"),
    ),
}

# The order-independent running balance check, one row per account and day.
_DAILY_BALANCE = f"""
    with movements as (
        select account_id, trans_date, signed_amount, balance_after,
               sum(signed_amount) over (partition by account_id order by trans_date) as computed
        from {TRANSACTION}
    ), days as (
        select account_id, trans_date, count(*) as transactions, sum(signed_amount) as net,
               (array_agg(balance_after
                          order by abs(balance_after - computed), balance_after))[1] as closing
        from movements
        group by account_id, trans_date
    )
    select *, lag(closing, 1, 0::numeric)
                  over (partition by account_id order by trans_date) as previous_closing
    from days
"""


def build_checks(settings: Settings) -> list[Check]:
    silver = db.fetch_all(settings, "select count(*) as loans from silver.loan")[0]
    loans_total = "select count(*) from gold.dim_loan"

    checks = [
        # DQ-G01
        Check(
            "DQ-G01",
            SNAPSHOT,
            ERROR,
            "The snapshot holds every Silver loan, with the same total original amount",
            f"select distinct loan_id from {SNAPSHOT}",
            gxe.ExpectTableRowCountToEqual(value=silver["loans"]),
            note=f"silver loans: {silver['loans']}",
        ),
        violations(
            "DQ-G01",
            SNAPSHOT,
            ERROR,
            "The snapshot holds every Silver loan, with the same total original amount",
            f"""
            select * from (
                select (select sum(amount) from silver.loan) as silver_amount,
                       (select sum(loan_amount) from {SNAPSHOT} where months_on_book = 0)
                           as gold_amount) totals
            where silver_amount is distinct from gold_amount
            """,
            total_query="select 1",
        ),
        # DQ-G02
        violations(
            "DQ-G02",
            SNAPSHOT,
            ERROR,
            "Paid amount at the last snapshot equals the matched repayments in Silver",
            f"""
            select f.loan_id, f.actual_paid, coalesce(sum(r.amount), 0) as silver_paid
            from {SNAPSHOT} f
            left join silver.loan_repayment r
              on r.loan_id = f.loan_id and r.is_matched and r.payment_date <= f.snapshot_date
            where f.is_last_snapshot
            group by f.loan_id, f.actual_paid
            having f.actual_paid <> coalesce(sum(r.amount), 0)
            """,
            total_query=loans_total,
        ),
        # DQ-G03
        violations(
            "DQ-G03",
            SNAPSHOT,
            ERROR,
            "Outstanding balance equals amount minus paid, zero within the payoff tolerance",
            f"""
            select f.* from {SNAPSHOT} f join gold.dim_loan l using (loan_id)
            where f.outstanding_balance <> case
                    when f.loan_amount - f.actual_paid <= {ARREARS_TOLERANCE} * l.duration then 0
                    else f.loan_amount - f.actual_paid end
               or f.outstanding_balance < 0
            """,
        ),
        # DQ-G04
        violations(
            "DQ-G04",
            TRANSACTION,
            WARN,
            "Previous day's balance plus the day's movements equals the recorded balance",
            f"""
            select * from ({_DAILY_BALANCE}) d
            where abs(previous_closing + net - closing) > {BALANCE_TOLERANCE} * transactions + 0.001
            """,
            total_query=f"select count(*) from (select distinct account_id, trans_date "
            f"from {TRANSACTION}) d",
            note=f"per account and day, tolerance {BALANCE_TOLERANCE} CZK per transaction",
        ),
    ]

    # DQ-G05
    for fact, keys in FOREIGN_KEYS.items():
        for column, dimension, key in keys:
            checks.append(
                violations(
                    "DQ-G05",
                    fact,
                    ERROR,
                    "Every key in the fact exists in its dimension",
                    f"select f.* from {fact} f left join {dimension} d on d.{key} = f.{column} "
                    f"where d.{key} is null",
                )
            )

    checks += [
        # DQ-G06
        Check(
            "DQ-G06",
            SNAPSHOT,
            WARN,
            f"Derived and official default agree for at least {AGREEMENT_THRESHOLD:.0f}% of loans",
            f"""
            select round(100.0 * count(*) filter (
                       where default_flag_derived = default_flag_official)
                   / nullif(count(*), 0), 2) as agreement_pct
            from {SNAPSHOT} where is_last_snapshot
            """,
            gxe.ExpectColumnValuesToBeBetween(
                column="agreement_pct", min_value=AGREEMENT_THRESHOLD, max_value=100
            ),
            note=f"at each loan's last snapshot, threshold {AGREEMENT_THRESHOLD}%",
        ),
        # DQ-G07
        violations(
            "DQ-G07",
            SNAPSHOT,
            ERROR,
            "One row per loan and month from origination to payoff or cut-off, no gap",
            f"""
            select f.loan_id
            from {SNAPSHOT} f join gold.dim_loan l using (loan_id)
            group by f.loan_id, l.origination_month_end
            having min(f.snapshot_date) <> l.origination_month_end
                or count(*) <> max(f.months_on_book) + 1
                or count(distinct f.months_on_book) <> count(*)
                or min(f.months_on_book) <> 0
                -- stopped before the cut-off without being paid off
                or (max(f.snapshot_date) < date '{CUTOFF}' and min(f.outstanding_balance) > 0)
                -- continued after being paid off
                or count(*) filter (where f.outstanding_balance = 0) > 1
            """,
            total_query=loans_total,
        ),
        # DQ-G08
        violations(
            "DQ-G08",
            SNAPSHOT,
            ERROR,
            "Segment exposures add up to total exposure; NPL ratio is between 0 and 1",
            f"""
            select f.snapshot_date
            from {SNAPSHOT} f left join gold.dim_segment s using (segment_key)
            group by f.snapshot_date
            having sum(f.outstanding_balance) filter (where s.segment_key is not null)
                       is distinct from sum(f.outstanding_balance)
                or sum(f.outstanding_balance) filter (where f.default_flag_derived)
                       > sum(f.outstanding_balance)
                or sum(f.outstanding_balance) < 0
            """,
            total_query=f"select count(distinct snapshot_date) from {SNAPSHOT}",
        ),
        # DQ-G09
        violations(
            "DQ-G09",
            SNAPSHOT,
            ERROR,
            "Snapshot dates are month-ends of complete months, up to the cut-off",
            f"""
            select f.* from {SNAPSHOT} f left join gold.dim_date d using (date_key)
            where d.date_key is null or not d.is_month_end or not d.is_complete_month
               or f.snapshot_date > date '{CUTOFF}'
            """,
        ),
        # DQ-G10
        violations(
            "DQ-G10",
            SNAPSHOT,
            WARN,
            "Loans with status A (finished, paid) have no balance at their last snapshot",
            f"""
            select f.loan_id, f.outstanding_balance
            from {SNAPSHOT} f join gold.dim_loan l using (loan_id)
            where f.is_last_snapshot and l.status = 'A' and f.outstanding_balance > 0
            """,
            total_query="select count(*) from gold.dim_loan where status = 'A'",
        ),
        # DQ-G11
        violations(
            "DQ-G11",
            SNAPSHOT,
            ERROR,
            "Stage, delinquency bucket and default flag agree with days past due",
            f"""
            select * from {SNAPSHOT}
            where dpd_derived <> 30 * installments_in_arrears
               or stage <> case when dpd_derived < 30 then 1
                                when dpd_derived < {DEFAULT_DPD} then 2 else 3 end
               or delinquency_bucket <> case when dpd_derived = 0 then 'Current'
                                             when dpd_derived < 30 then '1-29'
                                             when dpd_derived < 60 then '30-59'
                                             when dpd_derived < 90 then '60-89' else '90+' end
               or default_flag_derived <> (dpd_derived >= {DEFAULT_DPD})
            """,
        ),
        # DQ-G12
        violations(
            "DQ-G12",
            ACCOUNT_MONTH,
            ERROR,
            "Opening + inflow - outflow = closing, and flows equal the transactions",
            f"select * from {ACCOUNT_MONTH} "
            "where opening_balance + inflow - outflow <> closing_balance",
        ),
        violations(
            "DQ-G12",
            ACCOUNT_MONTH,
            ERROR,
            "Opening + inflow - outflow = closing, and flows equal the transactions",
            f"""
            select coalesce(m.account_id, t.account_id) as account_id,
                   coalesce(m.month_end, t.month_end) as month_end
            from {ACCOUNT_MONTH} m
            full join (
                select account_id,
                       (date_trunc('month', trans_date) + interval '1 month - 1 day')::date
                           as month_end,
                       count(*) as transactions,
                       coalesce(sum(amount) filter (where direction = 'credit'), 0) as inflow,
                       coalesce(sum(amount) filter (where direction = 'debit'), 0) as outflow
                from {TRANSACTION}
                group by 1, 2
            ) t on t.account_id = m.account_id and t.month_end = m.month_end
            where m.account_id is null or t.account_id is null
               or m.transaction_count <> t.transactions
               or m.inflow <> t.inflow or m.outflow <> t.outflow
            """,
        ),
        # DQ-G13
        violations(
            "DQ-G13",
            "gold.dim_loan",
            WARN,
            "Matched payments do not exceed the number of installments",
            "select * from gold.dim_loan where matched_payments > duration",
        ),
    ]
    return checks


def main() -> int:
    run_id = parse_run_id("Gate 2: data quality controls on the Gold layer", generate=False)
    settings = load_settings()
    batch_id = silver_batch(settings, run_id)
    return run_gate(settings, batch_id, "gate_2", "gold", build_checks(settings))


if __name__ == "__main__":
    sys.exit(main())
