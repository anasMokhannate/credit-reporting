"""Infrastructure smoke test: Spark -> Postgres round trip, plus tool versions.

Run with: python -m berka_mart.smoke
Proves that Spark starts, the JDBC driver loads, the warehouse is reachable,
the medallion schemas exist and Great Expectations imports. Leaves no table behind.
"""

import sys

import great_expectations as gx
import psycopg2
import pyspark

from berka_mart.common.config import SCHEMAS, load_settings
from berka_mart.common.spark import get_spark

SMOKE_TABLE = "dq._smoke_test"


def main() -> int:
    settings = load_settings()
    print(f"pyspark {pyspark.__version__}, great_expectations {gx.__version__}")
    print(f"warehouse {settings.jdbc_url}, spark master {settings.spark_master}")

    spark = get_spark("smoke", settings)
    try:
        written = spark.range(1000).withColumnRenamed("id", "n")
        written.write.jdbc(
            settings.jdbc_url, SMOKE_TABLE, mode="overwrite", properties=settings.jdbc_properties
        )
        read_back = spark.read.jdbc(
            settings.jdbc_url, SMOKE_TABLE, properties=settings.jdbc_properties
        ).count()
    finally:
        spark.stop()

    with (
        psycopg2.connect(
            host=settings.warehouse_host,
            port=settings.warehouse_port,
            dbname=settings.warehouse_db,
            user=settings.warehouse_user,
            password=settings.warehouse_password,
        ) as conn,
        conn.cursor() as cur,
    ):
        cur.execute(f"DROP TABLE {SMOKE_TABLE}")
        cur.execute(
            "SELECT schema_name FROM information_schema.schemata WHERE schema_name = ANY(%s)",
            (list(SCHEMAS),),
        )
        found = {row[0] for row in cur.fetchall()}

    missing = sorted(set(SCHEMAS) - found)
    raw_files = sorted(p.name for p in settings.raw_data_dir.glob("*.csv"))
    print(f"rows written and read back: {read_back}")
    print(f"schemas present: {sorted(found)}; missing: {missing}")
    print(f"raw CSV files in {settings.raw_data_dir}: {raw_files or 'none yet'}")

    if read_back != 1000 or missing:
        print("SMOKE TEST FAILED")
        return 1
    print("SMOKE TEST OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
