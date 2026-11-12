"""Silver build: typed, decoded and deduplicated tables from one Bronze batch.

Run with: python -m berka_mart.silver.build [--run-id ID]

- Reads the Bronze batch of the run (the latest batch when no run id is given).
- Rebuilds every silver.* table from that batch: Silver always holds exactly one
  batch, the one named in its _batch_id column.
- Rows that cannot be accepted go to silver.rejected with a reason, so that
  bronze rows = silver rows + rejected rows for every table.
- Builds silver.loan_repayment by matching loan-payment transactions to loans.
- Loads the reference data (code translations, district column names) into ref.*.
"""

from pyspark.sql import DataFrame, SparkSession

from berka_mart.bronze.batches import resolve_batch
from berka_mart.common import db
from berka_mart.common.config import Settings, load_settings
from berka_mart.common.runs import parse_run_id
from berka_mart.common.spark import get_spark
from berka_mart.silver.model import (
    CODE_MAPPING_TABLE,
    DISTRICT_COLUMN_TABLE,
    REJECTED_TABLE,
    REPAYMENT_TABLE,
    Table,
    build_tables,
    read_code_mappings,
    read_district_columns,
)
from berka_mart.silver.transform import match_repayments, rejected_rows, silver_rows, stage

_REFERENCE_DDL = [
    f"""
    create table if not exists {CODE_MAPPING_TABLE} (
        field     text not null,
        code      text not null,
        label     text not null,
        direction text,
        primary key (field, code)
    )
    """,
    f"""
    create table if not exists {DISTRICT_COLUMN_TABLE} (
        source_column text primary key,
        column_name   text not null,
        kind          text not null,
        description   text not null
    )
    """,
]

_REJECTED_DDL = f"""
create table if not exists {REJECTED_TABLE} (
    table_name    text        not null,
    source_row    text        not null,
    reason_code   text        not null,
    rule_id       text        not null,
    reason_detail text,
    run_id        text        not null,
    _batch_id     text        not null,
    rejected_ts   timestamptz not null
)
"""

_REPAYMENT_DDL = f"""
create table if not exists {REPAYMENT_TABLE} (
    trans_id        integer       primary key,
    account_id      integer       not null,
    loan_id         integer,
    payment_date    date          not null,
    amount          numeric(14,2) not null,
    expected_amount numeric(14,2),
    difference      numeric(14,2),
    match_status    text          not null,
    is_matched      boolean       not null,
    _batch_id       text          not null
)
"""


def load_reference(settings: Settings, mappings: list[dict], district_columns: list[dict]) -> None:
    """Copy the reference CSV files into ref.*, replacing the previous content."""
    with db.connect(settings) as conn, conn.cursor() as cur:
        for statement in _REFERENCE_DDL:
            cur.execute(statement)
        cur.execute(f"truncate {CODE_MAPPING_TABLE}, {DISTRICT_COLUMN_TABLE}")
        cur.executemany(
            f"insert into {CODE_MAPPING_TABLE} (field, code, label, direction) "
            "values (%(field)s, %(code)s, %(label)s, %(direction)s)",
            mappings,
        )
        cur.executemany(
            f"insert into {DISTRICT_COLUMN_TABLE} (source_column, column_name, kind, description) "
            "values (%(source_column)s, %(column_name)s, %(kind)s, %(description)s)",
            district_columns,
        )


def prepare_tables(settings: Settings, tables: tuple[Table, ...], batch_id: str) -> None:
    """Create the Silver tables if needed and empty them for the rebuild."""
    with db.connect(settings) as conn, conn.cursor() as cur:
        for table in tables:
            cur.execute(table.ddl())
        cur.execute(_REJECTED_DDL)
        cur.execute(_REPAYMENT_DDL)
        names = ", ".join([t.table for t in tables] + [REPAYMENT_TABLE])
        cur.execute(f"truncate {names}")
        # Rejects are kept per batch; only this batch's rejects are replaced.
        cur.execute(f"delete from {REJECTED_TABLE} where _batch_id = %s", (batch_id,))


def read_bronze(spark: SparkSession, settings: Settings, table: Table, batch_id: str) -> DataFrame:
    # batch_id comes from the manifest or was validated by parse_run_id.
    columns = ", ".join(f'"{c}"' for c in table.source.columns)
    query = f"(select {columns} from {table.source.table} where _batch_id = '{batch_id}') as b"
    return spark.read.jdbc(
        settings.jdbc_url, query, properties={**settings.jdbc_properties, "fetchsize": "10000"}
    )


def write(settings: Settings, df: DataFrame, table_name: str) -> None:
    df.write.option("batchsize", 10000).jdbc(
        settings.jdbc_url + "?reWriteBatchedInserts=true",
        table_name,
        mode="append",
        properties=settings.jdbc_properties,
    )


def main() -> None:
    run_id = parse_run_id("Build the Silver layer from a Bronze batch", generate=False)
    settings = load_settings()
    batch_id = resolve_batch(settings, run_id)
    print(f"Silver build, batch {batch_id}")

    mappings = read_code_mappings(settings.reference_dir)
    tables = build_tables(settings.reference_dir)
    load_reference(settings, mappings, read_district_columns(settings.reference_dir))
    prepare_tables(settings, tables, batch_id)

    spark = get_spark("silver_build", settings)
    try:
        silver: dict[str, DataFrame] = {}
        for table in tables:
            # Staged rows are used three times (Silver, rejects, children's foreign
            # keys): persist() keeps them so Bronze is read only once.
            staged = stage(read_bronze(spark, settings, table, batch_id), table, silver).persist()
            silver[table.name] = silver_rows(staged, table, mappings, batch_id)
            rejected = rejected_rows(staged, table, batch_id)

            write(settings, silver[table.name], table.table)
            write(settings, rejected, REJECTED_TABLE)
            print(
                f"  {table.table}: {silver[table.name].count()} rows, {rejected.count()} rejected"
            )

        repayments = match_repayments(silver["trans"], silver["loan"], batch_id).persist()
        write(settings, repayments, REPAYMENT_TABLE)
        matched = repayments.filter("is_matched").count()
        print(f"  {REPAYMENT_TABLE}: {repayments.count()} loan payments, {matched} matched")
    finally:
        spark.stop()
    print("Silver build finished")


if __name__ == "__main__":
    main()
