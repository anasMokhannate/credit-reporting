"""Silver transformations: pure Spark functions, with no database access.

For one Bronze table, stage() does the following, in this order:

1. Blank and whitespace-only values become NULL (and '?' in district).
2. Every column is converted to its real type (number, date).
3. Each row is tested. A row that fails is given a reason and goes to the
   rejects; it never reaches Silver and is never dropped silently.

   MISSING_VALUE   a mandatory column is empty                      (DQ-S01)
   INVALID_NUMBER  a number cannot be read                          (DQ-S01)
   INVALID_DATE    a date cannot be read or is outside 1993-1998    (DQ-S04)
   DUPLICATE       the key was already seen; the first row is kept  (DQ-S02)
   ORPHAN          a foreign key points to a row that does not exist (DQ-S06)

Unknown codes (a new k_symbol, for example) are not rejected: the row is kept
with an empty label and Gate 1 fails on DQ-S17, which stops the pipeline.
"""

from datetime import date
from itertools import chain

from pyspark.sql import Column as Col
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from berka_mart.silver.model import CODE, DATE, DECIMAL, INT, Table

# Event dates must fall inside the period covered by the data.
EVENT_DATE_MIN = date(1993, 1, 1)
EVENT_DATE_MAX = date(1998, 12, 31)
# A repayment matches when it is within this amount (CZK) of loan.payments.
MATCH_TOLERANCE = 1
LOAN_PAYMENT = "UVER"


def blank_to_null(value: Col, missing_markers: tuple[str, ...] = ()) -> Col:
    """Trim, then turn empty strings and 'unknown' markers into NULL."""
    trimmed = F.regexp_replace(value, r"^\s+|\s+$", "")
    missing = trimmed == ""
    if missing_markers:
        missing = missing | trimmed.isin(*missing_markers)
    return F.when(missing, None).otherwise(trimmed)


def parse_date(value: Col) -> Col:
    """YYMMDD (19xx), optionally followed by a time: '930705', '931107 00:00:00'."""
    digits = F.regexp_extract(value, r"^(\d{6})( \d{2}:\d{2}:\d{2})?$", 1)
    return F.try_to_timestamp(F.concat(F.lit("19"), digits), F.lit("yyyyMMdd")).cast("date")


def parse(value: Col, kind: str) -> Col:
    # try_cast returns NULL instead of failing when the text is not a number.
    if kind == INT:
        return value.try_cast("int")
    if kind == DECIMAL:
        return value.try_cast("decimal(14,2)")
    if kind == DATE:
        return parse_date(value)
    return value


def decode_birth_number(value: Col) -> tuple[Col, Col]:
    """birth_number is YYMMDD, with 50 added to the month for women.

    Returns (birth_date, gender). Both are NULL when the value is not a real date.
    """
    month = F.substring(value, 3, 2).try_cast("int")
    female = month > 50
    real_month = F.lpad(F.when(female, month - 50).otherwise(month).cast("string"), 2, "0")
    text = F.concat(F.lit("19"), F.substring(value, 1, 2), real_month, F.substring(value, 5, 2))
    birth_date = F.when(
        value.rlike(r"^\d{6}$"), F.try_to_timestamp(text, F.lit("yyyyMMdd")).cast("date")
    )
    gender = F.when(birth_date.isNotNull(), F.when(female, "F").otherwise("M"))
    return birth_date, gender


def _reason(condition: Col, code: str, rule_id: str, detail: str) -> Col:
    return F.when(
        condition,
        F.struct(
            F.lit(code).alias("reason_code"),
            F.lit(rule_id).alias("rule_id"),
            F.lit(detail).alias("reason_detail"),
        ),
    )


def stage(raw: DataFrame, table: Table, parents: dict[str, DataFrame]) -> DataFrame:
    """Type every row of a Bronze table and decide whether it is rejected.

    The result has the typed Silver columns, the original values in _raw and a
    _reason column: NULL for a valid row, the reject reason otherwise.
    """
    originals = [F.col(f"`{c.source}`") for c in table.columns]
    text = {
        c.name: blank_to_null(F.col("_raw")[c.source], table.missing_markers) for c in table.columns
    }
    df = raw.select(F.struct(*originals).alias("_raw")).select(
        "_raw",
        *[text[c.name].alias(f"_text_{c.name}") for c in table.columns],
        *[parse(text[c.name], c.kind).alias(c.name) for c in table.columns],
    )

    # Row-level tests. The first reason that applies is kept.
    reasons = []
    for c in table.columns:
        if c.mandatory:
            missing = F.col(f"_text_{c.name}").isNull()
            reasons.append(_reason(missing, "MISSING_VALUE", "DQ-S01", c.name))
    for c in table.columns:
        unreadable = F.col(f"_text_{c.name}").isNotNull() & F.col(c.name).isNull()
        if c.kind in (INT, DECIMAL):
            reasons.append(_reason(unreadable, "INVALID_NUMBER", "DQ-S01", c.name))
        if c.kind == DATE:
            outside = ~F.col(c.name).between(F.lit(EVENT_DATE_MIN), F.lit(EVENT_DATE_MAX))
            reasons.append(_reason(unreadable | outside, "INVALID_DATE", "DQ-S04", c.name))
    df = df.withColumn("_reason", F.coalesce(*reasons))

    # Duplicates, among valid rows only. Ordering by the whole row makes the
    # choice of the row that is kept repeatable.
    same_key = Window.partitionBy(F.col(table.key), F.col("_reason").isNull()).orderBy("_raw")
    df = df.withColumn("_rank", F.row_number().over(same_key))
    duplicate = _reason(F.col("_rank") > 1, "DUPLICATE", "DQ-S02", table.key)

    # Orphans: the foreign key must exist among the rows accepted in the parent.
    orphans = []
    for i, fk in enumerate(table.foreign_keys):
        marker = f"_parent_{i}"
        keys = parents[fk.parent].select(F.col(fk.parent_key).alias(marker))
        df = df.join(F.broadcast(keys), df[fk.column] == keys[marker], "left")
        orphans.append(_reason(F.col(marker).isNull(), "ORPHAN", "DQ-S06", fk.column))

    return df.withColumn("_reason", F.coalesce(F.col("_reason"), duplicate, *orphans))


def _lookup(mapping: dict[str, str], value: Col) -> Col:
    """Translate a code with a small in-memory map; NULL when the code is unknown."""
    if not mapping:
        return F.lit(None).cast("string")
    pairs = chain.from_iterable((F.lit(k), F.lit(v)) for k, v in mapping.items())
    return F.try_element_at(F.create_map(*pairs), value)


def silver_rows(staged: DataFrame, table: Table, mappings: list[dict], batch_id: str) -> DataFrame:
    """The valid rows, with labels and derived columns, shaped like the Silver table."""
    df = staged.filter(F.col("_reason").isNull())

    def mapping(field: str, attribute: str) -> dict[str, str]:
        return {m["code"]: m[attribute] for m in mappings if m["field"] == field and m[attribute]}

    for c in table.columns:
        if c.kind == CODE:
            df = df.withColumn(
                f"{c.name}_label", _lookup(mapping(c.code_field, "label"), df[c.name])
            )

    if table.name == "client":
        birth_date, gender = decode_birth_number(F.col("birth_number"))
        df = df.withColumn("birth_date", birth_date).withColumn("gender", gender)
    if table.name == "trans":
        # Amounts are always positive in the source; the type gives the direction.
        direction = _lookup(mapping("trans.type", "direction"), F.col("trans_type"))
        signed = F.when(direction == "credit", F.col("amount")).when(
            direction == "debit", -F.col("amount")
        )
        df = df.withColumn("direction", direction).withColumn("signed_amount", signed)

    return df.select(
        *[name for name, _ in table.silver_columns], F.lit(batch_id).alias("_batch_id")
    )


def rejected_rows(staged: DataFrame, table: Table, batch_id: str) -> DataFrame:
    """The rejected rows: the original row as JSON, with the reason."""
    return staged.filter(F.col("_reason").isNotNull()).select(
        F.lit(table.table).alias("table_name"),
        F.to_json("_raw").alias("source_row"),
        F.col("_reason.reason_code").alias("reason_code"),
        F.col("_reason.rule_id").alias("rule_id"),
        F.col("_reason.reason_detail").alias("reason_detail"),
        F.lit(batch_id).alias("run_id"),
        F.lit(batch_id).alias("_batch_id"),
        F.current_timestamp().alias("rejected_ts"),
    )


def match_repayments(trans: DataFrame, loan: DataFrame, batch_id: str) -> DataFrame:
    """One row per loan-payment transaction (k_symbol UVER), matched to its loan.

    A payment is MATCHED when the account has a loan, the payment is dated on or
    after the loan date and its amount is within 1 CZK of loan.payments.
    """
    payments = trans.filter(F.col("k_symbol") == LOAN_PAYMENT).select(
        "trans_id", "account_id", F.col("trans_date").alias("payment_date"), "amount"
    )
    loans = loan.select(
        "loan_id",
        F.col("account_id").alias("_loan_account"),
        "loan_date",
        F.col("payments").alias("expected_amount"),
    )
    difference = F.col("amount") - F.col("expected_amount")
    status = (
        F.when(F.col("loan_id").isNull(), "NO_LOAN")
        .when(F.col("payment_date") < F.col("loan_date"), "BEFORE_LOAN_DATE")
        .when(F.abs(difference) > MATCH_TOLERANCE, "AMOUNT_MISMATCH")
        .otherwise("MATCHED")
    )
    return (
        payments.join(F.broadcast(loans), F.col("account_id") == F.col("_loan_account"), "left")
        .withColumn("match_status", status)
        .select(
            "trans_id",
            "account_id",
            "loan_id",
            "payment_date",
            "amount",
            "expected_amount",
            difference.alias("difference"),
            "match_status",
            (F.col("match_status") == "MATCHED").alias("is_matched"),
            F.lit(batch_id).alias("_batch_id"),
        )
    )
