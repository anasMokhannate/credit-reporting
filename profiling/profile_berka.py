"""Profile the eight raw Berka files and write profiling/profiling_report.md.

Run with: make profile
Everything is read as text, exactly as Bronze will load it, so blanks and '?'
stay visible. The report answers the open items of the design brief (sections
2 and 8.2): end of data, sign convention, code value sets, null rates,
loan.amount = duration x payments, and the UVER repayment match rate.
"""

import re
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from berka_mart.common.config import load_settings
from berka_mart.common.spark import get_spark

REPORT_PATH = Path(__file__).resolve().parent / "profiling_report.md"

EXPECTED = {
    "account": (4500, ["account_id", "district_id", "frequency", "date"]),
    "client": (5369, ["client_id", "birth_number", "district_id"]),
    "disp": (5369, ["disp_id", "client_id", "account_id", "type"]),
    "trans": (
        1056320,
        [
            "trans_id",
            "account_id",
            "date",
            "type",
            "operation",
            "amount",
            "balance",
            "k_symbol",
            "bank",
            "account",
        ],
    ),
    "loan": (682, ["loan_id", "account_id", "date", "amount", "duration", "payments", "status"]),
    "order": (6471, ["order_id", "account_id", "bank_to", "account_to", "amount", "k_symbol"]),
    "card": (892, ["card_id", "disp_id", "type", "issued"]),
    "district": (77, [f"A{i}" for i in range(1, 17)]),
}

PRIMARY_KEYS = {
    "account": "account_id",
    "client": "client_id",
    "disp": "disp_id",
    "trans": "trans_id",
    "loan": "loan_id",
    "order": "order_id",
    "card": "card_id",
    "district": "A1",
}

# Candidate reporting cut-off used for the repayment analysis (confirmed in section 3).
CUTOFF = "1998-12-31"
# Loan payments are matched to loan.payments within this amount (CZK).
MATCH_TOLERANCE = 1

# Czech codes found in the data: (code, field, meaning).
GLOSSARY = [
    ("PRIJEM", "trans.type", "Income: money coming into the account (credit)"),
    ("VYDAJ", "trans.type", "Expense: money leaving the account (debit)"),
    ("VYBER", "trans.type, trans.operation", "Cash withdrawal (debit)"),
    ("VKLAD", "trans.operation", "Cash deposit"),
    ("VYBER KARTOU", "trans.operation", "Withdrawal by card"),
    ("PREVOD Z UCTU", "trans.operation", "Transfer from another account (incoming)"),
    ("PREVOD NA UCET", "trans.operation", "Transfer to another account (outgoing)"),
    ("UVER", "k_symbol", "Loan: a loan repayment"),
    ("UROK", "k_symbol", "Interest paid by the bank to the client"),
    ("SANKC. UROK", "k_symbol", "Penalty interest, charged when the balance is negative"),
    ("SLUZBY", "k_symbol", "Services: the fee for account statements"),
    ("SIPO", "k_symbol", "Household bills (rent, utilities)"),
    ("POJISTNE", "k_symbol", "Insurance payment"),
    ("DUCHOD", "k_symbol", "Pension received"),
    ("LEASING", "k_symbol (orders only)", "Leasing payment"),
    ("POPLATEK MESICNE", "account.frequency", "Statement issued monthly"),
    ("POPLATEK TYDNE", "account.frequency", "Statement issued weekly"),
    ("POPLATEK PO OBRATU", "account.frequency", "Statement issued after each transaction"),
    ("OWNER", "disp.type", "Owner of the account (the borrower, for a loan)"),
    ("DISPONENT", "disp.type", "Person allowed to use the account without owning it"),
    ("A", "loan.status", "Finished, fully paid"),
    ("B", "loan.status", "Finished, not fully paid"),
    ("C", "loan.status", "Running, no problem"),
    ("D", "loan.status", "Running, client in debt"),
]


def label(col: str) -> str:
    """SQL expression that keeps NULL, empty and whitespace-only values apart."""
    return (
        f"case when {col} is null then '<NULL>' when {col} = '' then '<empty string>' "
        f"when trim({col}) = '' then '<whitespace>' else {col} end"
    )


def ymd(col: str) -> str:
    """SQL expression parsing a YYMMDD text column (19xx century); NULL if invalid."""
    return f"to_date(try_to_timestamp(concat('19', substr({col}, 1, 6)), 'yyyyMMdd'))"


# Short English translation written next to each Czech word in the report.
CZECH = {
    "PRIJEM": "credit",
    "VYDAJ": "debit",
    "VYBER": "cash withdrawal",
    "VKLAD": "cash deposit",
    "VYBER KARTOU": "card withdrawal",
    "PREVOD Z UCTU": "incoming transfer",
    "PREVOD NA UCET": "outgoing transfer",
    "UVER": "loan payment",
    "UROK": "interest",
    "SANKC. UROK": "penalty interest",
    "SLUZBY": "statement fee",
    "SIPO": "household bills",
    "POJISTNE": "insurance",
    "DUCHOD": "pension",
    "POPLATEK MESICNE": "monthly statement",
    "POPLATEK TYDNE": "weekly statement",
    "POPLATEK PO OBRATU": "statement after each transaction",
    "DISPONENT": "authorised user",
}
# Loan status letters are translated only in a column named status.
STATUS = {
    "A": "finished, paid",
    "B": "finished, not paid",
    "C": "running, OK",
    "D": "running, in debt",
}
# Longest codes first, so that VYBER KARTOU wins over VYBER.
_CZECH_PATTERN = re.compile(
    r"(?<![\w.])("
    + "|".join(re.escape(code) for code in sorted(CZECH, key=len, reverse=True))
    + r")(?!\w)"
)


def translate(text: str) -> str:
    """Append the English meaning to every Czech code found in the text."""
    return _CZECH_PATTERN.sub(lambda m: f"{m.group(1)} ({CZECH[m.group(1)]})", text)


def render_cell(column: str, value) -> str:
    if value is None:
        return ""
    text = str(value)
    if column == "status" and text in STATUS:
        return f"{text} ({STATUS[text]})"
    return translate(text)


class Report:
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.lines: list[str] = []

    def title(self, text: str, level: int = 2) -> None:
        self.lines += ["", f"{'#' * level} {translate(text)}", ""]

    def text(self, text: str) -> None:
        self.lines += [translate(text), ""]

    def table(self, df: DataFrame, limit: int = 60) -> list:
        rows = df.limit(limit).collect()
        cols = df.columns
        self.lines.append("| " + " | ".join(cols) + " |")
        self.lines.append("|" + "---|" * len(cols))
        for row in rows:
            cells = [render_cell(col, value) for col, value in zip(cols, row, strict=True)]
            self.lines.append("| " + " | ".join(cells) + " |")
        self.lines.append("")
        return rows

    def sql(self, query: str, limit: int = 60) -> list:
        return self.table(self.spark.sql(query), limit)

    def write(self, path: Path) -> None:
        path.write_text("\n".join(self.lines) + "\n")


def load_raw(spark: SparkSession, raw_dir: Path) -> dict[str, DataFrame]:
    frames = {}
    for name in EXPECTED:
        df = (
            spark.read.option("header", True)
            .option("sep", ";")
            .option("quote", '"')
            .option("inferSchema", False)
            .csv(str(raw_dir / f"{name}.csv"))
        )
        df.createOrReplaceTempView(f"raw_{name}")
        frames[name] = df
    return frames


def create_typed_views(spark: SparkSession) -> None:
    spark.sql(f"""
        create or replace temp view t as
        select try_cast(trans_id as bigint) as trans_id,
               try_cast(account_id as int) as account_id,
               {ymd("date")} as d,
               type, operation, k_symbol, bank, account,
               try_cast(amount as decimal(18,2)) as amount,
               try_cast(balance as decimal(18,2)) as balance
        from raw_trans
    """)
    spark.sql("cache table t")
    spark.sql(f"""
        create or replace temp view l as
        select try_cast(loan_id as int) as loan_id,
               try_cast(account_id as int) as account_id,
               {ymd("date")} as d,
               try_cast(amount as decimal(18,2)) as amount,
               try_cast(duration as int) as duration,
               try_cast(payments as decimal(18,2)) as payments,
               status
        from raw_loan
    """)
    spark.sql(f"""
        create or replace temp view a as
        select try_cast(account_id as int) as account_id,
               try_cast(district_id as int) as district_id,
               frequency, {ymd("date")} as d
        from raw_account
    """)
    spark.sql("""
        create or replace temp view c as
        select try_cast(client_id as int) as client_id,
               try_cast(district_id as int) as district_id,
               birth_number,
               try_cast(substr(birth_number, 3, 2) as int) > 50 as is_female,
               to_date(try_to_timestamp(concat(
                   '19', substr(birth_number, 1, 2),
                   lpad(cast(try_cast(substr(birth_number, 3, 2) as int) % 50 as string), 2, '0'),
                   substr(birth_number, 5, 2)), 'yyyyMMdd')) as birth_date
        from raw_client
    """)
    spark.sql("""
        create or replace temp view dp as
        select try_cast(disp_id as int) as disp_id, try_cast(client_id as int) as client_id,
               try_cast(account_id as int) as account_id, type
        from raw_disp
    """)
    # One row per loan with its repayment (UVER) statistics up to the cut-off.
    # Matched payment: UVER transaction on the loan's account, on or after the loan
    # date, amount within MATCH_TOLERANCE of loan.payments.
    spark.sql(f"""
        create or replace temp view loan_pay as
        with u as (
            select l.loan_id, t.d as td, t.amount as tamount,
                   t.d >= l.d and abs(t.amount - l.payments) <= {MATCH_TOLERANCE} as matched
            from l join t on t.account_id = l.account_id and t.k_symbol = 'UVER'
        ),
        agg as (
            select loan_id,
                   count(*) as n_uver,
                   sum(case when matched then 1 else 0 end) as n_paid,
                   sum(case when matched then tamount else 0 end) as paid,
                   min(td) as first_pay,
                   count(distinct trunc(td, 'MM')) as n_months_paid
            from u group by loan_id
        ),
        m as (
            select l.*,
                   (year(date'{CUTOFF}') * 12 + month(date'{CUTOFF}'))
                   - (year(l.d) * 12 + month(l.d)) as months_elapsed
            from l
        )
        select m.*,
               coalesce(g.n_uver, 0) as n_uver,
               coalesce(g.n_paid, 0) as n_paid,
               coalesce(g.paid, 0) as paid,
               g.first_pay,
               coalesce(g.n_months_paid, 0) as n_months_paid,
               -- brief: first installment due in the month after the origination month
               least(m.duration, m.months_elapsed) as due_next_month,
               -- observed: installments fall on the 12th, first one on the first 12th
               -- on or after the loan date
               least(m.duration, m.months_elapsed + case when day(m.d) <= 12 then 1 else 0 end)
                   as due_on_12th
        from m left join agg g on g.loan_id = m.loan_id
    """)
    spark.sql("cache table loan_pay")


def section_glossary(r: Report) -> None:
    r.title("Glossary: Czech codes used in this report")
    r.text(
        "Amounts are in Czech koruna (CZK). `<NULL>` means no value in the file and "
        "`<whitespace>` a value made only of spaces."
    )
    r.lines.append("| code | field | meaning |")
    r.lines.append("|---|---|---|")
    for code, field, meaning in GLOSSARY:
        r.lines.append(f"| {code} | {field} | {meaning} |")
    r.lines.append("")


def section_files(r: Report, frames: dict[str, DataFrame]) -> None:
    r.title("1. Files, row counts and headers")
    r.lines.append("| table | rows | expected | rows ok | headers ok | columns |")
    r.lines.append("|---|---|---|---|---|---|")
    for name, (expected_rows, expected_cols) in EXPECTED.items():
        df = frames[name]
        rows = df.count()
        r.lines.append(
            f"| {name} | {rows} | {expected_rows} | {rows == expected_rows} "
            f"| {df.columns == expected_cols} | {', '.join(df.columns)} |"
        )
    r.lines.append("")

    r.title("Primary keys", 3)
    r.lines.append("| table | key | rows | distinct keys | null keys |")
    r.lines.append("|---|---|---|---|---|")
    for name, key in PRIMARY_KEYS.items():
        row = r.spark.sql(
            f"select count(*), count(distinct {key}), sum(case when {key} is null then 1 else 0 end)"
            f" from raw_{name}"
        ).first()
        r.lines.append(f"| {name} | {key} | {row[0]} | {row[1]} | {row[2]} |")
    r.lines.append("")


def section_dates(r: Report) -> None:
    r.title("2. Event dates")
    r.text("Raw YYMMDD values parsed with a 19xx century. `unparsed` counts values that fail.")
    r.sql(f"""
        select 'account.date' as field, min(d) as min_date, max(d) as max_date,
               sum(case when d is null then 1 else 0 end) as unparsed from a
        union all select 'loan.date', min(d), max(d), sum(case when d is null then 1 else 0 end) from l
        union all select 'trans.date', min(d), max(d), sum(case when d is null then 1 else 0 end) from t
        union all select 'card.issued', min(x), max(x), sum(case when x is null then 1 else 0 end)
                  from (select {ymd("issued")} as x from raw_card)
    """)
    r.title("card.issued time part", 3)
    r.sql("select substr(issued, 7) as time_part, count(*) as cards from raw_card group by 1")

    r.title("3. End of data (cut-off decision)")
    r.text("Transactions per month over the last months of the data.")
    r.sql("""
        select date_format(d, 'yyyy-MM') as month, count(*) as transactions,
               count(distinct d) as days_with_data, min(d) as first_day, max(d) as last_day,
               count(distinct account_id) as accounts
        from t where d >= date'1998-07-01' group by 1 order by 1
    """)
    r.text("Transactions per day at the end of December 1998, with the main posting types.")
    r.sql("""
        select d, count(*) as transactions,
               sum(case when k_symbol = 'UROK' then 1 else 0 end) as interest_postings,
               sum(case when k_symbol = 'SLUZBY' then 1 else 0 end) as fee_postings,
               sum(case when k_symbol = 'UVER' then 1 else 0 end) as loan_payments
        from t where d >= date'1998-12-18' group by d order by d
    """)
    r.text("Same view for the end of November 1998, for comparison.")
    r.sql("""
        select d, count(*) as transactions,
               sum(case when k_symbol = 'UROK' then 1 else 0 end) as interest_postings,
               sum(case when k_symbol = 'SLUZBY' then 1 else 0 end) as fee_postings,
               sum(case when k_symbol = 'UVER' then 1 else 0 end) as loan_payments
        from t where d between date'1998-11-18' and date'1998-11-30' group by d order by d
    """)


def section_trans(r: Report) -> None:
    r.title("4. Transactions")
    r.title("type", 3)
    r.sql(f"""
        select {label("type")} as type, count(*) as n, min(amount) as min_amount,
               max(amount) as max_amount
        from t group by 1 order by n desc
    """)
    r.title("type x operation", 3)
    r.sql(f"""
        select {label("type")} as type, {label("operation")} as operation, count(*) as n
        from t group by 1, 2 order by 1, n desc
    """)
    r.title("k_symbol", 3)
    r.sql(f"""
        select {label("k_symbol")} as k_symbol, count(*) as n,
               round(100.0 * count(*) / sum(count(*)) over (), 2) as pct
        from t group by 1 order by n desc
    """)
    r.title("Null and blank rates", 3)
    r.sql("""
        select col, sum(is_null) as nulls, sum(is_empty) as empty_strings,
               sum(is_ws) as whitespace_only, count(*) as total,
               round(100.0 * (sum(is_null) + sum(is_empty) + sum(is_ws)) / count(*), 2)
                   as pct_missing
        from (
            select stack(4, 'operation', operation, 'k_symbol', k_symbol,
                            'bank', bank, 'account', account) as (col, v) from t
        ) lateral view inline(array(named_struct(
            'is_null', case when v is null then 1 else 0 end,
            'is_empty', case when v = '' then 1 else 0 end,
            'is_ws', case when v <> '' and trim(v) = '' then 1 else 0 end))) x
        group by col order by col
    """)
    r.title("Amount and balance", 3)
    r.sql("""
        select sum(case when amount is null then 1 else 0 end) as amount_unparsed,
               sum(case when amount < 0 then 1 else 0 end) as amount_negative,
               sum(case when amount = 0 then 1 else 0 end) as amount_zero,
               min(amount) as min_amount, max(amount) as max_amount,
               sum(case when balance is null then 1 else 0 end) as balance_unparsed,
               sum(case when balance < 0 then 1 else 0 end) as balance_negative,
               min(balance) as min_balance, max(balance) as max_balance
        from t
    """)
    r.title("Running balance (sign convention)", 3)
    r.text(
        "Signed amount = +amount for PRIJEM, -amount otherwise. Rows ordered by "
        "(date, trans_id) per account. A break is |previous balance + signed amount - "
        "balance| > 0.01. A break is a possible ordering artefact when the row or the "
        "previous row falls on a day with several transactions on that account."
    )
    r.sql("""
        with o as (
            select *, case when type = 'PRIJEM' then amount else -amount end as signed,
                   lag(balance) over (partition by account_id order by d, trans_id) as pb,
                   count(*) over (partition by account_id, d) as n_day
            from t
        ),
        o2 as (
            select *, lag(n_day) over (partition by account_id order by d, trans_id) as prev_n_day
            from o
        )
        select sum(case when pb is null then 1 else 0 end) as first_rows,
               sum(case when pb is null and balance <> signed then 1 else 0 end)
                   as first_rows_balance_not_amount,
               sum(case when pb is not null then 1 else 0 end) as rows_checked,
               sum(case when abs(pb + signed - balance) > 0.01 then 1 else 0 end) as breaks,
               sum(case when abs(pb + signed - balance) > 0.01
                         and (n_day > 1 or prev_n_day > 1) then 1 else 0 end)
                   as breaks_possible_ordering_artefact,
               sum(case when abs(pb + signed - balance) > 0.01
                         and n_day = 1 and prev_n_day = 1 then 1 else 0 end) as breaks_unexplained
        from o2
    """)
    r.text("Size of the breaks on days with a single transaction (ordering cannot explain them).")
    r.sql("""
        with o as (
            select *, case when type = 'PRIJEM' then amount else -amount end as signed,
                   lag(balance) over (partition by account_id order by d, trans_id) as pb,
                   count(*) over (partition by account_id, d) as n_day
            from t
        ),
        o2 as (
            select *, lag(n_day) over (partition by account_id order by d, trans_id) as prev_n_day
            from o
        )
        select abs(pb + signed - balance) as abs_difference, count(*) as rows
        from o2 where n_day = 1 and prev_n_day = 1 and abs(pb + signed - balance) > 0.01
        group by 1 order by 1
    """)
    r.text(
        "Direction check on single-transaction days: does the balance move up (credit) or "
        "down (debit) by the amount, within 0.10?"
    )
    r.sql(f"""
        with o as (
            select *, lag(balance) over (partition by account_id order by d, trans_id) as pb,
                   count(*) over (partition by account_id, d) as n_day
            from t
        ),
        o2 as (
            select *, lag(n_day) over (partition by account_id order by d, trans_id) as prev_n_day
            from o
        )
        select type, {label("operation")} as operation, count(*) as rows,
               sum(case when abs(pb + amount - balance) <= 0.10 then 1 else 0 end) as moves_as_credit,
               sum(case when abs(pb - amount - balance) <= 0.10 then 1 else 0 end) as moves_as_debit
        from o2 where n_day = 1 and prev_n_day = 1 group by 1, 2 order by 1, 2
    """)


def section_loans(r: Report) -> None:
    r.title("5. Loans")
    r.title("Status", 3)
    r.sql("select status, count(*) as loans, sum(amount) as amount from l group by 1 order by 1")
    r.title("Duration", 3)
    r.sql("select duration, count(*) as loans from l group by 1 order by 1")
    r.title("Nulls, one loan per account, amount = duration x payments (DQ-S13)", 3)
    r.sql("""
        select count(*) as loans, count(distinct account_id) as distinct_accounts,
               sum(case when loan_id is null or account_id is null or d is null or amount is null
                         or duration is null or payments is null or status is null
                        then 1 else 0 end) as rows_with_null_or_unparsed,
               sum(case when abs(amount - duration * payments) > 1 then 1 else 0 end)
                   as amount_not_duration_x_payments,
               max(abs(amount - duration * payments)) as max_abs_difference,
               sum(case when payments <> floor(payments) then 1 else 0 end) as payments_with_decimals
        from l
    """)
    r.title("Amount quartiles (amount-band seed)", 3)
    r.sql("""
        select min(amount) as min, percentile_approx(amount, 0.25, 10000) as q1,
               percentile_approx(amount, 0.5, 10000) as median,
               percentile_approx(amount, 0.75, 10000) as q3, max(amount) as max
        from l
    """)
    r.title("Originations per year", 3)
    r.sql(
        "select year(d) as year, count(*) as loans, sum(amount) as amount from l group by 1 order by 1"
    )
    r.title("Status vs contractual end date (DQ-S12)", 3)
    r.text(
        "End month = origination month + duration. Finished (A, B) is expected when the end "
        "falls before 1999-01-01."
    )
    r.sql("""
        select status,
               sum(case when add_months(d, duration) < date'1999-01-01' then 1 else 0 end)
                   as end_before_1999,
               sum(case when add_months(d, duration) >= date'1999-01-01' then 1 else 0 end)
                   as end_1999_or_later,
               min(add_months(d, duration)) as earliest_end, max(add_months(d, duration)) as latest_end
        from l group by status order by status
    """)
    r.title("Loan date vs account opening date (DQ-S14)", 3)
    r.sql("""
        select sum(case when a.account_id is null then 1 else 0 end) as loans_without_account,
               sum(case when l.d < a.d then 1 else 0 end) as loan_before_account_opening,
               min(datediff(l.d, a.d)) as min_days_after_opening,
               percentile_approx(datediff(l.d, a.d), 0.5) as median_days_after_opening
        from l left join a on a.account_id = l.account_id
    """)


def section_parties(r: Report) -> None:
    r.title("6. Accounts, dispositions, clients, cards, districts")
    r.title("account.frequency", 3)
    r.sql(
        f"select {label('frequency')} as frequency, count(*) as n from a group by 1 order by n desc"
    )
    r.title("disp.type and owners per account (DQ-S10)", 3)
    r.sql(f"select {label('type')} as type, count(*) as n from dp group by 1 order by n desc")
    r.sql("""
        select count(*) as accounts_in_disp,
               sum(case when owners = 1 then 1 else 0 end) as with_exactly_one_owner,
               sum(case when owners <> 1 then 1 else 0 end) as with_other_owner_count,
               max(disps) as max_dispositions_per_account
        from (select account_id, sum(case when type = 'OWNER' then 1 else 0 end) as owners,
                     count(*) as disps from dp group by account_id)
    """)
    r.sql("""
        select count(*) as clients_in_disp, max(n) as max_dispositions_per_client
        from (select client_id, count(*) as n from dp group by client_id)
    """)
    r.title("Foreign keys (DQ-S06)", 3)
    r.sql("""
        select 'loan -> account' as fk, count(*) as orphans from l left anti join a using (account_id)
        union all select 'disp -> account', count(*) from dp left anti join a using (account_id)
        union all select 'disp -> client', count(*) from dp left anti join c using (client_id)
        union all select 'trans -> account', count(*) from
            (select distinct account_id from t) x left anti join a using (account_id)
        union all select 'order -> account', count(*) from
            (select try_cast(account_id as int) as account_id from raw_order) o
            left anti join a using (account_id)
        union all select 'card -> disp', count(*) from
            (select try_cast(disp_id as int) as disp_id from raw_card) k
            left anti join dp using (disp_id)
        union all select 'account -> district', count(*) from a left anti join
            (select try_cast(A1 as int) as district_id from raw_district) d using (district_id)
        union all select 'client -> district', count(*) from c left anti join
            (select try_cast(A1 as int) as district_id from raw_district) d using (district_id)
    """)
    r.title("Clients: birth_number decoding (DQ-S08)", 3)
    r.sql("""
        select count(*) as clients,
               sum(case when is_female then 1 else 0 end) as female,
               sum(case when not is_female then 1 else 0 end) as male,
               sum(case when birth_date is null then 1 else 0 end) as invalid_birth_dates,
               min(birth_date) as oldest, max(birth_date) as youngest
        from c
    """)
    r.title("Borrowers: age at loan date and geography", 3)
    r.sql("""
        with b as (
            select l.loan_id, l.d, c.birth_date, c.district_id as owner_district,
                   a.district_id as account_district,
                   floor(months_between(l.d, c.birth_date) / 12) as age
            from l join dp on dp.account_id = l.account_id and dp.type = 'OWNER'
                   join c on c.client_id = dp.client_id
                   join a on a.account_id = l.account_id
        )
        select count(*) as loans_with_owner, min(age) as min_age, max(age) as max_age,
               sum(case when age < 18 then 1 else 0 end) as under_18,
               sum(case when age < 30 then 1 else 0 end) as band_under_30,
               sum(case when age between 30 and 44 then 1 else 0 end) as band_30_44,
               sum(case when age between 45 and 59 then 1 else 0 end) as band_45_59,
               sum(case when age >= 60 then 1 else 0 end) as band_60_plus,
               sum(case when owner_district <> account_district then 1 else 0 end)
                   as owner_district_differs_from_account_district
        from b
    """)
    r.title("Cards", 3)
    r.sql(f"select {label('type')} as type, count(*) as n from raw_card group by 1 order by n desc")
    r.sql(f"""
        select count(*) as cards,
               sum(case when k.issued < a.d then 1 else 0 end) as issued_before_account_opening
        from (select try_cast(disp_id as int) as disp_id, {ymd("issued")} as issued from raw_card) k
        join dp using (disp_id) join a on a.account_id = dp.account_id
    """)
    r.title("Districts: '?' values (DQ-S11) and regions", 3)
    conditions = " or ".join(f"A{i} = '?'" for i in range(1, 17))
    flags = ", ".join(f"case when A{i} = '?' then 'A{i}' end" for i in range(1, 17))
    r.sql(f"""
        select A1, A2, A3, concat_ws(', ', {flags}) as columns_with_question_mark
        from raw_district where {conditions}
    """)
    r.sql("""
        select A3 as region, count(*) as districts from raw_district group by 1 order by 1
    """)


def section_orders(r: Report) -> None:
    r.title("7. Standing orders")
    r.sql(f"""
        select {label("k_symbol")} as k_symbol, count(*) as n from raw_order group by 1 order by n desc
    """)
    r.title("UVER standing orders vs loans (DQ-S19, second part)", 3)
    r.sql("""
        with o as (
            select try_cast(account_id as int) as account_id,
                   try_cast(amount as decimal(18,2)) as amount
            from raw_order where k_symbol = 'UVER'
        ),
        per_loan as (
            select l.loan_id, l.payments, count(o.account_id) as n_orders,
                   max(case when o.amount = l.payments then 1 else 0 end) as exact,
                   max(abs(o.amount - l.payments)) as max_diff
            from l left join o on o.account_id = l.account_id group by l.loan_id, l.payments
        )
        select (select count(*) from o) as uver_orders,
               (select count(*) from o left anti join l using (account_id))
                   as uver_orders_on_accounts_without_loan,
               count(*) as loans,
               sum(case when n_orders = 0 then 1 else 0 end) as loans_without_uver_order,
               sum(case when n_orders = 1 then 1 else 0 end) as loans_with_one_uver_order,
               sum(case when n_orders > 1 then 1 else 0 end) as loans_with_several,
               sum(exact) as loans_with_order_amount_equal_payments,
               max(max_diff) as max_abs_difference
        from per_loan
    """)


def arrears_by_status(due: str) -> str:
    return f"""
        select status, count(*) as loans,
               sum(case when {due} - n_paid < 0 then 1 else 0 end) as paid_ahead,
               sum(case when {due} - n_paid = 0 then 1 else 0 end) as arrears_0,
               sum(case when {due} - n_paid = 1 then 1 else 0 end) as arrears_1,
               sum(case when {due} - n_paid = 2 then 1 else 0 end) as arrears_2,
               sum(case when {due} - n_paid >= 3 then 1 else 0 end) as arrears_3_plus,
               max({due} - n_paid) as max_arrears
        from loan_pay group by status order by status
    """


def agreement(due: str, threshold: int) -> str:
    derived = f"({due} - n_paid >= {threshold})"
    return f"""
        select '{due}' as due_convention, {threshold} as default_from_installments_in_arrears,
               sum(case when {derived} = (status in ('B', 'D')) then 1 else 0 end) as loans_in_agreement,
               count(*) as loans,
               round(100.0 * sum(case when {derived} = (status in ('B', 'D')) then 1 else 0 end)
                     / count(*), 2) as pct_agreement,
               sum(case when {derived} and status in ('A', 'C') then 1 else 0 end)
                   as derived_bad_official_good,
               sum(case when not {derived} and status in ('B', 'D') then 1 else 0 end)
                   as official_bad_derived_good
        from loan_pay
    """


def section_repayments(r: Report) -> None:
    r.title("8. Repayment matching (go/no-go for derived delinquency)")
    r.title("UVER transactions", 3)
    r.sql(f"""
        select {label("type")} as type, {label("operation")} as operation, count(*) as n,
               min(d) as first_date, max(d) as last_date
        from t where k_symbol = 'UVER' group by 1, 2 order by n desc
    """)
    r.text("Day of month of UVER transactions.")
    r.sql(
        """
        select day(d) as day_of_month, count(*) as payments
        from t where k_symbol = 'UVER' group by 1 order by payments desc
    """,
        limit=10,
    )
    r.title("Amount paid vs loan.payments", 3)
    r.text("Difference between the transaction amount and loan.payments, on loan accounts.")
    r.sql("""
        select t.amount - l.payments as amount_minus_payments, count(*) as transactions,
               count(distinct l.loan_id) as loans
        from t join l on l.account_id = t.account_id where t.k_symbol = 'UVER'
        group by 1 order by transactions desc
    """)
    r.text("Transaction amount compared with the UVER standing order of the same account.")
    r.sql("""
        with o as (
            select try_cast(account_id as int) as account_id,
                   try_cast(amount as decimal(18,2)) as order_amount
            from raw_order where k_symbol = 'UVER'
        )
        select t.amount = o.order_amount as equals_standing_order, count(*) as transactions
        from t join l on l.account_id = t.account_id join o on o.account_id = l.account_id
        where t.k_symbol = 'UVER' group by 1
    """)
    r.title("Position relative to the loan date", 3)
    r.sql("""
        select sum(case when l.loan_id is null then 1 else 0 end) as on_accounts_without_loan,
               sum(case when t.d < l.d then 1 else 0 end) as before_loan_date,
               sum(case when t.d = l.d then 1 else 0 end) as on_loan_date,
               sum(case when t.d > l.d then 1 else 0 end) as after_loan_date,
               count(*) as uver_transactions
        from t left join l on l.account_id = t.account_id where t.k_symbol = 'UVER'
    """)
    r.title("Match rate (DQ-S19)", 3)
    r.text(
        f"Match rule: k_symbol = UVER on the loan's account, dated on or after the loan date, "
        f"amount within {MATCH_TOLERANCE} CZK of loan.payments."
    )
    r.sql("""
        select count(*) as loans,
               sum(case when n_paid > 0 then 1 else 0 end) as loans_with_matched_payments,
               round(100.0 * sum(case when n_paid > 0 then 1 else 0 end) / count(*), 2)
                   as pct_loans_matched,
               sum(n_uver) as uver_transactions, sum(n_paid) as matched_transactions,
               sum(case when n_uver <> n_paid then 1 else 0 end) as loans_with_unmatched_uver_rows,
               sum(case when n_paid > duration then 1 else 0 end) as loans_with_more_payments_than_duration,
               sum(case when n_months_paid < n_uver then 1 else 0 end)
                   as loans_with_several_payments_in_one_month
        from loan_pay
    """)
    r.title("First payment vs origination month", 3)
    r.text(
        "Months between the origination month and the month of the first payment, split by "
        "whether the loan was granted up to the 12th of the month."
    )
    r.sql("""
        select day(d) <= 12 as granted_up_to_the_12th,
               (year(first_pay) * 12 + month(first_pay)) - (year(d) * 12 + month(d))
                   as months_after_origination_month,
               count(*) as loans
        from loan_pay group by 1, 2 order by 1, 2
    """)
    r.title(f"Installments in arrears at {CUTOFF}, by status", 3)
    r.text(
        "Installments in arrears = installments due - installments paid. Two due-date "
        "conventions are compared."
    )
    r.text("**Convention of the brief** (first installment due in the month after origination):")
    r.sql(arrears_by_status("due_next_month"))
    r.text(
        "**Observed convention** (first installment due on the first 12th on or after the "
        "loan date):"
    )
    r.sql(arrears_by_status("due_on_12th"))
    r.title("Fully repaid check, by status", 3)
    r.sql("""
        select status, count(*) as loans,
               sum(case when n_paid = duration then 1 else 0 end) as paid_exactly_duration,
               sum(case when n_paid < duration then 1 else 0 end) as paid_fewer,
               sum(case when n_paid > duration then 1 else 0 end) as paid_more,
               sum(amount) as total_amount, sum(paid) as total_paid
        from loan_pay group by status order by status
    """)
    r.title("Agreement of the derived flag with official status (B, D)", 3)
    r.text("Threshold 3 = DPD 90+ (derived default). Threshold 1 = any installment in arrears.")
    for due in ("due_next_month", "due_on_12th"):
        for threshold in (3, 1):
            r.sql(agreement(due, threshold))


def main() -> None:
    settings = load_settings()
    spark = get_spark("profiling", settings)
    try:
        frames = load_raw(spark, settings.raw_data_dir)
        create_typed_views(spark)
        r = Report(spark)
        r.lines.append("# Berka profiling report")
        r.lines.append("")
        r.text(
            f"Generated by `profiling/profile_berka.py` on {datetime.now():%Y-%m-%d %H:%M} "
            f"from `{settings.raw_data_dir}`. Do not edit by hand; conclusions drawn from "
            "these numbers live in `docs/`."
        )
        section_glossary(r)
        section_files(r, frames)
        section_dates(r)
        section_trans(r)
        section_loans(r)
        section_parties(r)
        section_orders(r)
        section_repayments(r)
        r.write(REPORT_PATH)
        print(f"Report written to {REPORT_PATH}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
