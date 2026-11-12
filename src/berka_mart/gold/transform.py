"""Gold transformations: pure Spark functions, with no database access.

Every function takes Silver DataFrames and returns one Gold table. The rules
they implement (when an installment is due, what counts as default, ...) are the
ones recorded in docs/design_decisions.md.
"""

from pyspark.sql import Column as Col
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from berka_mart.gold.model import (
    ARREARS_TOLERANCE,
    CUTOFF,
    DATA_START,
    DEFAULT_DPD,
    DUE_DAY,
    segments,
)


def date_key(value: Col) -> Col:
    """A date as the integer YYYYMMDD, the key of dim_date."""
    return F.date_format(value, "yyyyMMdd").cast("int")


def month_start(value: Col) -> Col:
    return F.trunc(value, "MM")


def months_between(later: Col, earlier: Col) -> Col:
    """Whole calendar months from one month to another (same month = 0)."""
    return F.months_between(month_start(later), month_start(earlier)).cast("int")


# --- Dimensions ---------------------------------------------------------------


def dim_date(spark: SparkSession) -> DataFrame:
    """One row per day of the period covered by the data."""
    days = spark.sql(
        f"select explode(sequence(date'{DATA_START}', date'{CUTOFF}', interval 1 day)) as date"
    )
    return days.select(
        date_key(F.col("date")).alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "yyyy-MM").alias("year_month"),
        F.last_day("date").alias("month_end"),
        (F.col("date") == F.last_day("date")).alias("is_month_end"),
        # A month is complete when the data covers it to its last day.
        (F.last_day("date") <= F.lit(CUTOFF)).alias("is_complete_month"),
    )


def dim_geography(district: DataFrame) -> DataFrame:
    return district.select(
        "district_id",
        "district_name",
        "region",
        "inhabitants",
        "cities",
        "urban_ratio",
        "average_salary",
        "unemployment_rate_1995",
        "unemployment_rate_1996",
        "entrepreneurs_per_1000",
        "crimes_1995",
        "crimes_1996",
        "_batch_id",
    )


def dim_customer(client: DataFrame) -> DataFrame:
    return client.select("client_id", "gender", "birth_date", "district_id", "_batch_id")


def account_owners(disp: DataFrame) -> DataFrame:
    """account_id -> client_id of the owner (one owner per account, rule DQ-S10)."""
    return disp.filter(F.col("disp_type") == "OWNER").select(
        "account_id", F.col("client_id").alias("owner_client_id")
    )


def dim_account(account: DataFrame, disp: DataFrame) -> DataFrame:
    return account.join(account_owners(disp), "account_id", "left").select(
        "account_id",
        "frequency",
        "frequency_label",
        "opening_date",
        F.col("district_id").alias("branch_district_id"),
        "owner_client_id",
        "_batch_id",
    )


def dim_segment(spark: SparkSession, amount_bands: list[dict]) -> DataFrame:
    return spark.createDataFrame(
        segments(amount_bands),
        "segment_key int, age_band string, amount_band string, duration_band string",
    )


def age_band(age: Col) -> Col:
    return (
        F.when(age.isNull(), "Unknown")
        .when(age < 30, "Under 30")
        .when(age < 45, "30-44")
        .when(age < 60, "45-59")
        .otherwise("60+")
    )


def amount_band(amount: Col, amount_bands: list[dict]) -> Col:
    """The band whose upper bound is the first one not below the amount."""
    band = None
    for row in amount_bands:
        if row["upper_bound"] is None:
            continue
        condition = amount <= row["upper_bound"]
        label = row["amount_band"]
        band = F.when(condition, label) if band is None else band.when(condition, label)
    last = next(row["amount_band"] for row in amount_bands if row["upper_bound"] is None)
    return band.otherwise(last)


def dim_loan(
    loan: DataFrame,
    account: DataFrame,
    disp: DataFrame,
    client: DataFrame,
    repayment: DataFrame,
    segment: DataFrame,
    amount_bands: list[dict],
) -> DataFrame:
    """One row per loan: the contract, the borrower, the segment, the due dates."""
    borrower = client.select(
        F.col("client_id").alias("owner_client_id"),
        "birth_date",
        F.col("district_id").alias("home_district_id"),
    )
    branch = account.select("account_id", F.col("district_id").alias("branch_district_id"))
    paid = (
        repayment.filter("is_matched")
        .groupBy("loan_id")
        .agg(F.count("*").alias("matched_payments"), F.sum("amount").alias("matched_amount"))
    )

    # Installments are collected on the 12th: the first one is due on the first
    # 12th on or after the loan date, the others on every following 12th.
    twelfth = F.make_date(F.year("loan_date"), F.month("loan_date"), F.lit(DUE_DAY))
    first_due = F.when(F.dayofmonth("loan_date") <= DUE_DAY, twelfth).otherwise(
        F.add_months(twelfth, 1)
    )
    age = F.floor(F.months_between("loan_date", "birth_date") / 12).cast("int")

    df = (
        loan.join(F.broadcast(account_owners(disp)), "account_id", "left")
        .join(F.broadcast(borrower), "owner_client_id", "left")
        .join(F.broadcast(branch), "account_id", "left")
        .join(F.broadcast(paid), "loan_id", "left")
        .withColumn("age_at_origination", age)
        .withColumn("age_band", age_band(F.col("age_at_origination")))
        .withColumn("amount_band", amount_band(F.col("amount"), amount_bands))
        .withColumn("duration_band", F.concat(F.col("duration").cast("string"), F.lit(" months")))
        .withColumn("first_due_date", first_due)
        .withColumn("matched_payments", F.coalesce("matched_payments", F.lit(0)).cast("int"))
    )
    return df.join(
        F.broadcast(segment), ["age_band", "amount_band", "duration_band"], "left"
    ).select(
        "loan_id",
        "account_id",
        F.col("owner_client_id").alias("client_id"),
        # Borrower geography is where the owner lives, not where the branch is.
        F.col("home_district_id").alias("district_id"),
        "branch_district_id",
        "segment_key",
        "loan_date",
        F.last_day("loan_date").alias("origination_month_end"),
        F.year("loan_date").alias("vintage_year"),
        "amount",
        "duration",
        "payments",
        "first_due_date",
        F.add_months("first_due_date", F.col("duration") - 1).alias("last_due_date"),
        "status",
        "status_label",
        F.col("status").isin("B", "D").alias("default_flag_official"),
        "age_at_origination",
        "age_band",
        "amount_band",
        "duration_band",
        "matched_payments",
        F.coalesce("matched_amount", F.lit(0)).cast("decimal(14,2)").alias("matched_amount"),
        F.when(F.col("matched_payments") > 0, "MATCHED")
        .otherwise("UNMATCHED")
        .alias("repayment_match_status"),
        "_batch_id",
    )


# --- Facts --------------------------------------------------------------------


def delinquency_bucket(dpd: Col) -> Col:
    return (
        F.when(dpd <= 0, "Current")
        .when(dpd < 30, "1-29")
        .when(dpd < 60, "30-59")
        .when(dpd < 90, "60-89")
        .otherwise("90+")
    )


def stage(dpd: Col) -> Col:
    return F.when(dpd < 30, 1).when(dpd < DEFAULT_DPD, 2).otherwise(3)


def fact_loan_snapshot(loans: DataFrame, repayment: DataFrame) -> DataFrame:
    """One row per loan and month-end, from origination to payoff or the cut-off.

    For each month-end the row compares what should have been paid by then
    (installments due x payment) with what was paid (matched repayments), and
    derives the balance, the arrears and the delinquency from the difference.
    """
    # 1. One row per loan for every month-end from origination to the cut-off.
    months = F.sequence(
        month_start(F.col("loan_date")), F.lit(CUTOFF.replace(day=1)), F.expr("interval 1 month")
    )
    grid = loans.withColumn("_month", F.explode(months)).withColumn(
        "snapshot_date", F.last_day("_month")
    )

    # 2. What was paid, month by month, then accumulated.
    paid_by_month = (
        repayment.filter("is_matched")
        .groupBy("loan_id", F.last_day("payment_date").alias("snapshot_date"))
        .agg(F.sum("amount").alias("paid_in_month"))
    )
    so_far = (
        Window.partitionBy("loan_id")
        .orderBy("snapshot_date")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    df = (
        grid.join(paid_by_month, ["loan_id", "snapshot_date"], "left")
        .withColumn("paid_in_month", F.coalesce("paid_in_month", F.lit(0)).cast("decimal(14,2)"))
        .withColumn("actual_paid", F.sum("paid_in_month").over(so_far).cast("decimal(14,2)"))
    )

    # 3. What should have been paid: one installment per 12th reached, at most
    #    `duration` of them. The 12th always falls before the month-end.
    due = F.least(
        F.col("duration"),
        F.greatest(F.lit(0), months_between(F.col("snapshot_date"), F.col("first_due_date")) + 1),
    )
    df = df.withColumn("installments_due", due).withColumn(
        "expected_paid", (F.col("installments_due") * F.col("payments")).cast("decimal(14,2)")
    )

    # 4. Balance, arrears and delinquency.
    arrears = F.greatest(F.col("expected_paid") - F.col("actual_paid"), F.lit(0))
    # Payments can be up to 1 CZK short of the installment without being late.
    beyond_tolerance = F.greatest(
        arrears - F.lit(ARREARS_TOLERANCE) * F.col("installments_due"), F.lit(0)
    )
    # A loan whose installments were each paid a few cents short ends with a
    # remainder of a few CZK. Within the tolerance, that remainder is not a
    # balance: the loan is paid off.
    remaining = F.col("amount") - F.col("actual_paid")
    paid_off = remaining <= F.lit(ARREARS_TOLERANCE) * F.col("duration")
    df = (
        df.withColumn(
            "outstanding_balance",
            F.when(paid_off, F.lit(0)).otherwise(remaining).cast("decimal(14,2)"),
        )
        .withColumn("arrears_amount", arrears.cast("decimal(14,2)"))
        .withColumn(
            "installments_in_arrears",
            F.coalesce(F.ceil(F.try_divide(beyond_tolerance, F.col("payments"))), F.lit(0)).cast(
                "int"
            ),
        )
        .withColumn("dpd_derived", F.col("installments_in_arrears") * 30)
    )

    # 5. Stop after the month in which the balance reaches zero.
    in_order = Window.partitionBy("loan_id").orderBy("snapshot_date")
    latest_first = Window.partitionBy("loan_id").orderBy(F.col("snapshot_date").desc())
    df = (
        df.withColumn("_previous_balance", F.lag("outstanding_balance").over(in_order))
        .filter(F.col("_previous_balance").isNull() | (F.col("_previous_balance") > 0))
        .withColumn("is_last_snapshot", F.row_number().over(latest_first) == 1)
    )

    return df.select(
        "loan_id",
        "snapshot_date",
        date_key(F.col("snapshot_date")).alias("date_key"),
        "account_id",
        "client_id",
        "district_id",
        "segment_key",
        F.col("amount").alias("loan_amount"),
        "outstanding_balance",
        "expected_paid",
        "actual_paid",
        "paid_in_month",
        "arrears_amount",
        "installments_due",
        "installments_in_arrears",
        "dpd_derived",
        delinquency_bucket(F.col("dpd_derived")).alias("delinquency_bucket"),
        stage(F.col("dpd_derived")).alias("stage"),
        (F.col("dpd_derived") >= DEFAULT_DPD).alias("default_flag_derived"),
        "default_flag_official",
        months_between(F.col("snapshot_date"), F.col("loan_date")).alias("months_on_book"),
        (F.col("duration") - F.col("installments_due")).alias("months_remaining"),
        (F.col("outstanding_balance") > 0).alias("is_active"),
        "is_last_snapshot",
        "_batch_id",
    )


def fact_transaction(trans: DataFrame, repayment: DataFrame) -> DataFrame:
    """One row per transaction, flagged when it is a matched loan repayment."""
    matched = repayment.filter("is_matched").select(
        "trans_id", F.col("loan_id").alias("matched_loan_id")
    )
    return trans.join(F.broadcast(matched), "trans_id", "left").select(
        "trans_id",
        "account_id",
        date_key(F.col("trans_date")).alias("date_key"),
        "trans_date",
        "trans_type",
        "trans_type_label",
        "direction",
        "operation",
        "operation_label",
        "k_symbol",
        "k_symbol_label",
        "amount",
        "signed_amount",
        F.col("balance").alias("balance_after"),
        F.col("matched_loan_id").isNotNull().alias("is_loan_repayment"),
        "matched_loan_id",
        "_batch_id",
    )


def daily_closing_balance(trans: DataFrame) -> DataFrame:
    """The bank's balance at the end of each account-day.

    Several transactions can share a day and their order within the day is not
    known, so "the last balance of the day" cannot be read directly. The balance
    the account should have at the end of the day is the sum of all movements up
    to that day; the day's closing balance is the recorded balance closest to it.
    """
    to_date = (
        Window.partitionBy("account_id")
        .orderBy("trans_date")
        .rangeBetween(Window.unboundedPreceding, Window.currentRow)
    )
    return (
        trans.withColumn("_computed", F.sum("signed_amount").over(to_date))
        .groupBy("account_id", "trans_date")
        .agg(
            F.min_by("balance", F.abs(F.col("balance") - F.col("_computed"))).alias(
                "closing_balance"
            ),
            F.sum("signed_amount").alias("net_amount"),
            F.count("*").alias("transaction_count"),
        )
    )


def fact_account_month(trans: DataFrame) -> DataFrame:
    """One row per account and month with activity: money in, money out, balances.

    opening_balance and closing_balance are computed from the movements, so
    opening + inflow - outflow = closing exactly. source_closing_balance is the
    balance recorded by the bank, which can differ by small rounding amounts.
    """
    credit = F.when(F.col("direction") == "credit", F.col("amount")).otherwise(0)
    debit = F.when(F.col("direction") == "debit", F.col("amount")).otherwise(0)
    month_end = F.last_day("trans_date")

    flows = trans.groupBy("account_id", month_end.alias("month_end")).agg(
        F.sum(credit).alias("inflow"),
        F.sum(debit).alias("outflow"),
        F.count("*").cast("int").alias("transaction_count"),
        F.max("_batch_id").alias("_batch_id"),
    )
    recorded = (
        daily_closing_balance(trans)
        .groupBy("account_id", month_end.alias("month_end"))
        .agg(F.max_by("closing_balance", "trans_date").alias("source_closing_balance"))
    )
    so_far = (
        Window.partitionBy("account_id")
        .orderBy("month_end")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    net = F.col("inflow") - F.col("outflow")
    return (
        flows.join(recorded, ["account_id", "month_end"], "left")
        .withColumn("closing_balance", F.sum(net).over(so_far))
        .select(
            "account_id",
            "month_end",
            date_key(F.col("month_end")).alias("date_key"),
            (F.col("closing_balance") - net).cast("decimal(14,2)").alias("opening_balance"),
            F.col("inflow").cast("decimal(14,2)").alias("inflow"),
            F.col("outflow").cast("decimal(14,2)").alias("outflow"),
            F.col("closing_balance").cast("decimal(14,2)").alias("closing_balance"),
            "source_closing_balance",
            "transaction_count",
            # No statement fees were posted in the last month of the data.
            (F.col("month_end") == F.lit(CUTOFF)).alias("statement_fees_missing"),
            "_batch_id",
        )
    )
