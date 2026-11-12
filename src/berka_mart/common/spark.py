"""Spark session factory shared by every job."""

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

from berka_mart.common.config import Settings

# Used only when no local jar is configured (SPARK_JDBC_JAR); Spark then
# downloads the driver from Maven Central on first use.
POSTGRES_JDBC_PACKAGE = "org.postgresql:postgresql:42.7.4"


def get_spark(app_name: str, settings: Settings) -> SparkSession:
    # Spark starts Python workers for some operations; they must use the same
    # interpreter as this process, not whichever python3 is first on the PATH.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName(app_name)
        .master(settings.spark_master)
        .config("spark.driver.memory", settings.spark_driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        # The data is small (about 1M rows): few partitions beat the default 200.
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.showConsoleProgress", "false")
    )

    jar = settings.spark_jdbc_jar
    if jar and Path(jar).is_file():
        builder = builder.config("spark.jars", jar)
    else:
        builder = builder.config("spark.jars.packages", POSTGRES_JDBC_PACKAGE)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
