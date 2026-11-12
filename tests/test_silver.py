from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from berka_mart.common.config import load_settings
from berka_mart.common.spark import get_spark
from berka_mart.silver.model import build_tables, read_code_mappings
from berka_mart.silver.transform import (
    blank_to_null,
    decode_birth_number,
    match_repayments,
    rejected_rows,
    silver_rows,
    stage,
)

REFERENCE = Path(__file__).parents[1] / "reference"
TABLES = {t.name: t for t in build_tables(REFERENCE)}
MAPPINGS = read_code_mappings(REFERENCE)


@pytest.fixture(scope="module")
def spark():
    import os

    os.environ.setdefault("WAREHOUSE_PASSWORD", "unused")
    os.environ["SPARK_MASTER"] = "local[1]"
    session = get_spark("test_silver", load_settings())
    yield session
    session.stop()


def test_every_code_in_the_mappings_is_unique():
    keys = [(m["field"], m["code"]) for m in MAPPINGS]
    assert len(keys) == len(set(keys))


def test_ddl_types_and_primary_key():
    ddl = TABLES["loan"].ddl()
    assert "loan_date date not null" in ddl
    assert "amount numeric(14,2) not null" in ddl
    assert "status_label text" in ddl
    assert "primary key (loan_id)" in ddl


def test_blank_to_null(spark):
    df = spark.createDataFrame([("",), ("  ",), (" SIPO ",), ("?",)], ["v"])
    values = [r[0] for r in df.select(blank_to_null(F.col("v"), ("?",))).collect()]
    assert values == [None, None, "SIPO", None]


def test_decode_birth_number(spark):
    df = spark.createDataFrame([("706213",), ("450204",), ("451345",), ("abc",)], ["b"])
    birth_date, gender = decode_birth_number(F.col("b"))
    rows = df.select(birth_date.alias("d"), gender.alias("g")).collect()
    assert (rows[0]["d"], rows[0]["g"]) == (date(1970, 12, 13), "F")  # month 62 = December
    assert (rows[1]["d"], rows[1]["g"]) == (date(1945, 2, 4), "M")
    assert (rows[2]["d"], rows[2]["g"]) == (None, None)  # month 13 does not exist
    assert (rows[3]["d"], rows[3]["g"]) == (None, None)


def test_loan_rows_are_typed_or_rejected_with_a_reason(spark):
    loan = TABLES["loan"]
    columns = list(loan.source.columns)
    raw = spark.createDataFrame(
        [
            ("1", "10", "930705", "96396", "12", "8033.00", "B"),  # valid
            ("2", "10", "930705", "", "12", "8033.00", "B"),  # amount missing
            ("3", "10", "930705", "abc", "12", "8033.00", "B"),  # amount unreadable
            ("4", "10", "931345", "96396", "12", "8033.00", "B"),  # impossible date
            ("5", "10", "990105", "96396", "12", "8033.00", "B"),  # outside 1993-1998
            ("1", "10", "930705", "96396", "12", "8033.00", "B"),  # duplicate of loan 1
            ("6", "99", "930705", "96396", "12", "8033.00", "B"),  # account does not exist
            ("7", "10", "930705", "96396", "12", "8033.00", "Z"),  # unknown status: kept
        ],
        columns,
    )
    accounts = spark.createDataFrame([(10,)], ["account_id"])

    staged = stage(raw, loan, {"account": accounts}).persist()
    silver = {r["loan_id"]: r for r in silver_rows(staged, loan, MAPPINGS, "b1").collect()}
    rejected = rejected_rows(staged, loan, "b1").collect()

    assert set(silver) == {1, 7}
    assert silver[1]["loan_date"] == date(1993, 7, 5)
    assert silver[1]["amount"] == Decimal("96396.00")
    assert silver[1]["status_label"] == "Finished, not paid"
    assert silver[7]["status_label"] is None  # left for DQ-S17 to catch
    assert len(silver) + len(rejected) == raw.count()

    reasons = sorted((r["reason_code"], r["rule_id"], r["reason_detail"]) for r in rejected)
    assert reasons == [
        ("DUPLICATE", "DQ-S02", "loan_id"),
        ("INVALID_DATE", "DQ-S04", "loan_date"),
        ("INVALID_DATE", "DQ-S04", "loan_date"),
        ("INVALID_NUMBER", "DQ-S01", "amount"),
        ("MISSING_VALUE", "DQ-S01", "amount"),
        ("ORPHAN", "DQ-S06", "account_id"),
    ]
    assert '"loan_id":"6"' in next(
        r["source_row"] for r in rejected if r["reason_code"] == "ORPHAN"
    )


def test_trans_direction_and_blank_codes(spark):
    trans = TABLES["trans"]
    raw = spark.createDataFrame(
        [
            ("1", "10", "930101", "PRIJEM", "VKLAD", "700.00", "700.00", "", None, None),
            ("2", "10", "930102", "VYDAJ", "VYBER", "200.00", "500.00", " ", "AB", "123"),
        ],
        list(trans.source.columns),
    )
    accounts = spark.createDataFrame([(10,)], ["account_id"])
    staged = stage(raw, trans, {"account": accounts})
    rows = {r["trans_id"]: r for r in silver_rows(staged, trans, MAPPINGS, "b1").collect()}

    assert rows[1]["direction"] == "credit" and rows[1]["signed_amount"] == Decimal("700.00")
    assert rows[2]["direction"] == "debit" and rows[2]["signed_amount"] == Decimal("-200.00")
    assert rows[1]["k_symbol"] is None and rows[2]["k_symbol"] is None  # blanks become NULL
    assert rows[1]["operation_label"] == "Cash deposit"


def test_match_repayments(spark):
    trans = spark.createDataFrame(
        [
            (1, 10, date(1993, 8, 12), Decimal("8033.20"), "UVER"),  # within 1 CZK
            (2, 10, date(1993, 9, 12), Decimal("8041.00"), "UVER"),  # 8 CZK off
            (3, 10, date(1993, 6, 12), Decimal("8033.00"), "UVER"),  # before the loan
            (4, 20, date(1993, 8, 12), Decimal("500.00"), "UVER"),  # account without loan
            (5, 10, date(1993, 8, 13), Decimal("8033.00"), "SIPO"),  # not a loan payment
        ],
        "trans_id int, account_id int, trans_date date, amount decimal(14,2), k_symbol string",
    )
    loan = spark.createDataFrame(
        [(100, 10, date(1993, 7, 5), Decimal("8033.00"))],
        "loan_id int, account_id int, loan_date date, payments decimal(14,2)",
    )
    rows = match_repayments(trans, loan, "b1").collect()
    status = {r["trans_id"]: r["match_status"] for r in rows}

    assert status == {1: "MATCHED", 2: "AMOUNT_MISMATCH", 3: "BEFORE_LOAN_DATE", 4: "NO_LOAN"}
    assert [r["trans_id"] for r in rows if r["is_matched"]] == [1]
