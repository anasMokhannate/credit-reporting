"""The eight Berka source files and the Bronze tables they load into."""

from dataclasses import dataclass

AUDIT_COLUMNS = ("_ingest_ts", "_source_file", "_batch_id")
MANIFEST_TABLE = "bronze.ingest_manifest"


@dataclass(frozen=True)
class Source:
    name: str
    columns: tuple[str, ...]
    # "order" is a reserved word in SQL, so that file loads into bronze.orders.
    table_name: str | None = None

    @property
    def file_name(self) -> str:
        return f"{self.name}.csv"

    @property
    def table(self) -> str:
        return f"bronze.{self.table_name or self.name}"

    @property
    def header(self) -> str:
        return ";".join(self.columns)


SOURCES = (
    Source("account", ("account_id", "district_id", "frequency", "date")),
    Source("client", ("client_id", "birth_number", "district_id")),
    Source("disp", ("disp_id", "client_id", "account_id", "type")),
    Source(
        "trans",
        (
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
        ),
    ),
    Source("loan", ("loan_id", "account_id", "date", "amount", "duration", "payments", "status")),
    Source(
        "order",
        ("order_id", "account_id", "bank_to", "account_to", "amount", "k_symbol"),
        table_name="orders",
    ),
    Source("card", ("card_id", "disp_id", "type", "issued")),
    Source("district", tuple(f"A{i}" for i in range(1, 17))),
)
