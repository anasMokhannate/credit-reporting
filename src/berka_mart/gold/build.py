"""Gold build: the star schema and the monthly loan snapshot, from Silver.

Run with: python -m berka_mart.gold.build [--run-id ID]

- Reads only Silver tables; Bronze and the raw files are never touched here.
- Rebuilds every gold.* table: like Silver, Gold holds exactly one batch.
- Dimensions are built first, then the facts that refer to them.
"""

from pyspark.sql import DataFrame, SparkSession

from berka_mart.common import db
from berka_mart.common.config import Settings, load_settings
from berka_mart.common.runs import parse_run_id
from berka_mart.common.spark import get_spark
from berka_mart.gold import transform as t
from berka_mart.gold.model import AMOUNT_BAND_DDL, AMOUNT_BAND_TABLE, DDL, read_amount_bands


def silver_batch(settings: Settings, run_id: str | None) -> str:
    """The batch Silver currently holds; it must be the one of this run."""
    rows = db.fetch_all(settings, "select distinct _batch_id from silver.loan")
    if len(rows) != 1:
        raise SystemExit("Silver is empty or holds several batches: run the Silver build first")
    batch_id = rows[0]["_batch_id"]
    if run_id is not None and run_id != batch_id:
        raise SystemExit(f"Silver holds batch {batch_id}, not {run_id}: run the Silver build first")
    return batch_id


def prepare_tables(settings: Settings, amount_bands: list[dict]) -> None:
    """Create the Gold tables if needed, empty them, and load the amount bands."""
    with db.connect(settings) as conn, conn.cursor() as cur:
        for statement in DDL.values():
            cur.execute(statement)
        cur.execute(f"truncate {', '.join(DDL)}")
        cur.execute(AMOUNT_BAND_DDL)
        cur.execute(f"truncate {AMOUNT_BAND_TABLE}")
        cur.executemany(
            f"insert into {AMOUNT_BAND_TABLE} (band_order, amount_band, upper_bound) "
            "values (%(band_order)s, %(amount_band)s, %(upper_bound)s)",
            amount_bands,
        )


def read_silver(spark: SparkSession, settings: Settings, name: str) -> DataFrame:
    return spark.read.jdbc(
        settings.jdbc_url,
        f"silver.{name}",
        properties={**settings.jdbc_properties, "fetchsize": "10000"},
    )


def write(settings: Settings, df: DataFrame, table_name: str) -> None:
    df.write.option("batchsize", 10000).jdbc(
        settings.jdbc_url + "?reWriteBatchedInserts=true",
        table_name,
        mode="append",
        properties=settings.jdbc_properties,
    )
    print(f"  {table_name}: written")


def main() -> None:
    run_id = parse_run_id("Build the Gold layer from Silver", generate=False)
    settings = load_settings()
    batch_id = silver_batch(settings, run_id)
    print(f"Gold build, batch {batch_id}")

    amount_bands = read_amount_bands(settings.reference_dir)
    prepare_tables(settings, amount_bands)

    spark = get_spark("gold_build", settings)
    try:
        silver = {
            name: read_silver(spark, settings, name)
            for name in ("district", "account", "client", "disp", "loan", "loan_repayment")
        }
        # The transactions feed two facts: keep them in memory after the first read.
        trans = read_silver(spark, settings, "trans").persist()
        repayment = silver["loan_repayment"].persist()

        segment = t.dim_segment(spark, amount_bands)
        loans = t.dim_loan(
            silver["loan"],
            silver["account"],
            silver["disp"],
            silver["client"],
            repayment,
            segment,
            amount_bands,
        ).persist()

        write(settings, t.dim_date(spark), "gold.dim_date")
        write(settings, t.dim_geography(silver["district"]), "gold.dim_geography")
        write(settings, t.dim_customer(silver["client"]), "gold.dim_customer")
        write(settings, t.dim_account(silver["account"], silver["disp"]), "gold.dim_account")
        write(settings, segment, "gold.dim_segment")
        write(settings, loans, "gold.dim_loan")

        write(settings, t.fact_loan_snapshot(loans, repayment), "gold.fact_loan_snapshot")
        write(settings, t.fact_transaction(trans, repayment), "gold.fact_transaction")
        write(settings, t.fact_account_month(trans), "gold.fact_account_month")
    finally:
        spark.stop()
    print("Gold build finished")


if __name__ == "__main__":
    main()
