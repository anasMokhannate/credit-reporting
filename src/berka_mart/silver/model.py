"""What each Silver table is made of.

A Table lists, column by column, where a value comes from in Bronze, what it is
called in Silver and what type it must have. The transformation and the quality
gate both read this description, so they cannot drift apart.

The code translations and the district column names are reference data, kept as
CSV files in reference/ and not in the code.
"""

import csv
from dataclasses import dataclass
from pathlib import Path

from berka_mart.bronze.sources import SOURCES, Source

INT = "int"
DECIMAL = "decimal"
DATE = "date"  # YYMMDD in the source, optionally followed by a time
TEXT = "text"
CODE = "code"  # text, with an English label looked up in the code mappings

POSTGRES_TYPES = {
    INT: "integer",
    DECIMAL: "numeric(14,2)",
    DATE: "date",
    TEXT: "text",
    CODE: "text",
}

REJECTED_TABLE = "silver.rejected"
REPAYMENT_TABLE = "silver.loan_repayment"
CODE_MAPPING_TABLE = "ref.code_mapping"
DISTRICT_COLUMN_TABLE = "ref.district_column"


@dataclass(frozen=True)
class Column:
    source: str  # column in the Bronze table
    name: str  # column in the Silver table
    kind: str
    mandatory: bool = False
    code_field: str | None = None  # "field" in reference/code_mappings.csv


@dataclass(frozen=True)
class ForeignKey:
    column: str
    parent: str  # Silver table name
    parent_key: str


@dataclass(frozen=True)
class Table:
    name: str
    source: Source
    key: str
    columns: tuple[Column, ...]
    foreign_keys: tuple[ForeignKey, ...] = ()
    # Columns computed by the transformation: (name, Postgres type).
    derived: tuple[tuple[str, str], ...] = ()
    # Source values that mean "unknown" and become NULL ('?' in district).
    missing_markers: tuple[str, ...] = ()

    @property
    def table(self) -> str:
        return f"silver.{self.name}"

    @property
    def silver_columns(self) -> list[tuple[str, str]]:
        """Every column of the Silver table as (name, Postgres type), in order."""
        columns = []
        for c in self.columns:
            columns.append((c.name, POSTGRES_TYPES[c.kind]))
            if c.kind == CODE:
                columns.append((f"{c.name}_label", "text"))
        return columns + list(self.derived)

    @property
    def text_columns(self) -> list[str]:
        return [name for name, pg_type in self.silver_columns if pg_type == "text"]

    def ddl(self) -> str:
        mandatory = {c.name for c in self.columns if c.mandatory}
        lines = [
            f"{name} {pg_type}{' not null' if name in mandatory else ''}"
            for name, pg_type in self.silver_columns
        ]
        lines += ["_batch_id text not null", f"primary key ({self.key})"]
        return f"create table if not exists {self.table} (\n    " + ",\n    ".join(lines) + "\n)"


def read_code_mappings(reference_dir: Path) -> list[dict]:
    with open(reference_dir / "code_mappings.csv", newline="", encoding="utf-8") as f:
        return [{k: (v or None) for k, v in row.items()} for row in csv.DictReader(f)]


def read_district_columns(reference_dir: Path) -> list[dict]:
    with open(reference_dir / "district_columns.csv", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def build_tables(reference_dir: Path) -> tuple[Table, ...]:
    """The eight Silver tables, parents before children (foreign keys need that order)."""
    src = {s.name: s for s in SOURCES}

    def key(source: str, name: str | None = None) -> Column:
        return Column(source, name or source, INT, mandatory=True)

    def code(source: str, name: str, field: str, mandatory: bool = False) -> Column:
        return Column(source, name, CODE, mandatory, field)

    to_account = ForeignKey("account_id", "account", "account_id")
    to_district = ForeignKey("district_id", "district", "district_id")

    district_columns = tuple(
        Column(row["source_column"], row["column_name"], row["kind"], row["source_column"] == "A1")
        for row in read_district_columns(reference_dir)
    )

    return (
        Table("district", src["district"], "district_id", district_columns, missing_markers=("?",)),
        Table(
            "account",
            src["account"],
            "account_id",
            (
                key("account_id"),
                key("district_id"),
                code("frequency", "frequency", "account.frequency", mandatory=True),
                Column("date", "opening_date", DATE, mandatory=True),
            ),
            (to_district,),
        ),
        Table(
            "client",
            src["client"],
            "client_id",
            (
                key("client_id"),
                Column("birth_number", "birth_number", TEXT, mandatory=True),
                key("district_id"),
            ),
            (to_district,),
            derived=(("birth_date", "date"), ("gender", "text")),
        ),
        Table(
            "disp",
            src["disp"],
            "disp_id",
            (
                key("disp_id"),
                key("client_id"),
                key("account_id"),
                code("type", "disp_type", "disp.type", mandatory=True),
            ),
            (ForeignKey("client_id", "client", "client_id"), to_account),
        ),
        Table(
            "loan",
            src["loan"],
            "loan_id",
            (
                key("loan_id"),
                key("account_id"),
                Column("date", "loan_date", DATE, mandatory=True),
                Column("amount", "amount", DECIMAL, mandatory=True),
                Column("duration", "duration", INT, mandatory=True),
                Column("payments", "payments", DECIMAL, mandatory=True),
                code("status", "status", "loan.status", mandatory=True),
            ),
            (to_account,),
        ),
        Table(
            "orders",
            src["order"],
            "order_id",
            (
                key("order_id"),
                key("account_id"),
                Column("bank_to", "bank_to", TEXT),
                Column("account_to", "account_to", TEXT),
                Column("amount", "amount", DECIMAL, mandatory=True),
                code("k_symbol", "k_symbol", "order.k_symbol"),
            ),
            (to_account,),
        ),
        Table(
            "card",
            src["card"],
            "card_id",
            (
                key("card_id"),
                key("disp_id"),
                code("type", "card_type", "card.type", mandatory=True),
                Column("issued", "issued_date", DATE, mandatory=True),
            ),
            (ForeignKey("disp_id", "disp", "disp_id"),),
        ),
        Table(
            "trans",
            src["trans"],
            "trans_id",
            (
                key("trans_id"),
                key("account_id"),
                Column("date", "trans_date", DATE, mandatory=True),
                code("type", "trans_type", "trans.type", mandatory=True),
                code("operation", "operation", "trans.operation"),
                Column("amount", "amount", DECIMAL, mandatory=True),
                Column("balance", "balance", DECIMAL, mandatory=True),
                code("k_symbol", "k_symbol", "trans.k_symbol"),
                Column("bank", "bank", TEXT),
                Column("account", "counterparty_account", TEXT),
            ),
            (to_account,),
            derived=(("direction", "text"), ("signed_amount", "numeric(14,2)")),
        ),
    )
