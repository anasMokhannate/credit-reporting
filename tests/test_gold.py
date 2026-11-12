import os
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from berka_mart.common.config import load_settings
from berka_mart.common.spark import get_spark
from berka_mart.gold import transform as t
from berka_mart.gold.model import read_amount_bands, segments

REFERENCE = Path(__file__).parents[1] / "reference"
AMOUNT_BANDS = read_amount_bands(REFERENCE)

LOAN_SCHEMA = (
    "loan_id int, account_id int, client_id int, district_id int, segment_key int, "
    "loan_date date, amount decimal(14,2), duration int, payments decimal(14,2), "
    "first_due_date date, default_flag_official boolean, _batch_id string"
)
REPAYMENT_SCHEMA = "loan_id int, payment_date date, amount decimal(14,2), is_matched boolean"


@pytest.fixture(scope="module")
def spark():
    os.environ.setdefault("WAREHOUSE_PASSWORD", "unused")
    os.environ["SPARK_MASTER"] = "local[1]"
    session = get_spark("test_gold", load_settings())
    yield session
    session.stop()


def loan(spark, loan_date, first_due, amount="12000.00", duration=12, payments="1000.00"):
    row = (1, 10, 100, 5, 1, loan_date, Decimal(amount), duration, Decimal(payments))
    return spark.createDataFrame([row + (first_due, False, "b1")], LOAN_SCHEMA)


def snapshots(spark, loans, payments):
    rows = [(1, day, Decimal(amount), True) for day, amount in payments]
    repayment = spark.createDataFrame(rows, REPAYMENT_SCHEMA)
    result = t.fact_loan_snapshot(loans, repayment).orderBy("snapshot_date").collect()
    return {r["snapshot_date"]: r for r in result}


def test_segments_have_unique_keys_and_cover_every_combination():
    rows = segments(AMOUNT_BANDS)
    assert len(rows) == 5 * 4 * 5
    assert len({r[0] for r in rows}) == len(rows)


def test_amount_band_boundaries(spark):
    df = spark.createDataFrame(
        [(Decimal("66696.00"),), (Decimal("66697.00"),), (Decimal("300000.00"),)],
        "amount decimal(14,2)",
    )
    bands = [r[0] for r in df.select(t.amount_band(df["amount"], AMOUNT_BANDS)).collect()]
    assert bands == ["Up to 66,696", "66,697 to 116,832", "Over 210,744"]


def test_loan_paid_on_time_is_current_and_stops_at_payoff(spark):
    # Granted on the 20th: the first installment is due on the 12th of the next month.
    loans = loan(spark, date(1997, 1, 20), date(1997, 2, 12))
    paid = [(date(1997, m, 12), "999.70") for m in range(2, 13)] + [(date(1998, 1, 12), "999.70")]
    rows = snapshots(spark, loans, paid)

    assert list(rows)[0] == date(1997, 1, 31) and list(rows)[-1] == date(1998, 1, 31)
    assert len(rows) == 13  # one row per month, none after the payoff month

    first = rows[date(1997, 1, 31)]
    assert first["installments_due"] == 0 and first["outstanding_balance"] == Decimal("12000.00")

    middle = rows[date(1997, 6, 30)]
    assert middle["installments_due"] == 5
    assert middle["expected_paid"] == Decimal("5000.00")
    assert middle["actual_paid"] == Decimal("4998.50")
    # 1.50 CZK short over five installments is within tolerance: not in arrears.
    assert middle["installments_in_arrears"] == 0 and middle["delinquency_bucket"] == "Current"
    assert middle["stage"] == 1 and middle["months_on_book"] == 5

    last = rows[date(1998, 1, 31)]
    # 3.60 CZK remain after twelve payments: within tolerance, so the loan is paid off.
    assert last["outstanding_balance"] == Decimal("0.00")
    assert last["is_last_snapshot"] and not last["is_active"]


def test_loan_granted_before_the_12th_is_due_the_same_month(spark):
    loans = loan(spark, date(1998, 9, 5), date(1998, 9, 12))
    rows = snapshots(spark, loans, [(date(1998, 9, 12), "1000.00")])

    assert rows[date(1998, 9, 30)]["installments_due"] == 1
    assert rows[date(1998, 9, 30)]["installments_in_arrears"] == 0


def test_missed_payments_move_the_loan_through_the_stages(spark):
    loans = loan(spark, date(1998, 5, 20), date(1998, 6, 12))
    # Pays June, then nothing more. The cut-off is December 1998.
    rows = snapshots(spark, loans, [(date(1998, 6, 12), "1000.00")])

    assert list(rows)[-1] == date(1998, 12, 31)  # unpaid loans keep rows until the cut-off
    expected = {
        date(1998, 6, 30): (0, 0, "Current", 1, False),
        date(1998, 7, 31): (1, 30, "30-59", 2, False),
        date(1998, 8, 31): (2, 60, "60-89", 2, False),
        date(1998, 9, 30): (3, 90, "90+", 3, True),
        date(1998, 12, 31): (6, 180, "90+", 3, True),
    }
    for day, (arrears, dpd, bucket, stage, default) in expected.items():
        r = rows[day]
        assert (
            r["installments_in_arrears"],
            r["dpd_derived"],
            r["delinquency_bucket"],
            r["stage"],
            r["default_flag_derived"],
        ) == (arrears, dpd, bucket, stage, default)
    assert rows[date(1998, 12, 31)]["arrears_amount"] == Decimal("6000.00")
    assert rows[date(1998, 12, 31)]["outstanding_balance"] == Decimal("11000.00")


def test_account_month_balances(spark):
    trans = spark.createDataFrame(
        [
            (10, date(1997, 1, 5), "credit", Decimal("1000.00"), Decimal("1000.00"), "b1"),
            # Two movements on the same day: the order within the day is unknown.
            (10, date(1997, 1, 20), "debit", Decimal("300.00"), Decimal("900.00"), "b1"),
            (10, date(1997, 1, 20), "credit", Decimal("200.00"), Decimal("1200.00"), "b1"),
            (10, date(1997, 3, 2), "debit", Decimal("400.00"), Decimal("500.00"), "b1"),
        ],
        "account_id int, trans_date date, direction string, amount decimal(14,2), "
        "balance decimal(14,2), _batch_id string",
    ).selectExpr("*", "case when direction = 'credit' then amount else -amount end signed_amount")
    rows = {r["month_end"]: r for r in t.fact_account_month(trans).collect()}

    january = rows[date(1997, 1, 31)]
    assert (january["opening_balance"], january["inflow"], january["outflow"]) == (0, 1200, 300)
    assert january["closing_balance"] == Decimal("900.00")
    assert january["source_closing_balance"] == Decimal("900.00")  # not 1200.00
    assert january["transaction_count"] == 3

    march = rows[date(1997, 3, 31)]  # February has no activity and no row
    assert march["opening_balance"] == Decimal("900.00")
    assert march["closing_balance"] == Decimal("500.00")
    assert len(rows) == 2
