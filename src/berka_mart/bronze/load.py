"""Bronze load: the eight raw files into bronze.*, as text, one batch per run.

Run with: python -m berka_mart.bronze.load [--run-id ID]

- Every column is loaded as text and nothing is cleaned, so blanks and '?' stay
  visible. Three audit columns are added: _ingest_ts, _source_file, _batch_id.
- Tables are append-only: each run adds one batch. Re-running the same run id
  replaces that batch only.
- bronze.ingest_manifest records, per batch and file, the row count, header and
  checksum measured directly on the file. Gate 0 compares the load against it.
- A file that is missing or has an unexpected header is recorded in the manifest
  but not loaded; Gate 0 then fails and stops the pipeline.
"""

from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from berka_mart.bronze.files import inspect_file
from berka_mart.bronze.sources import MANIFEST_TABLE, SOURCES, Source
from berka_mart.common import db
from berka_mart.common.config import Settings, load_settings
from berka_mart.common.runs import parse_run_id
from berka_mart.common.spark import get_spark

# With this marker as nullValue, a quoted empty string ("") stays an empty string
# and only a truly absent value becomes NULL. Spark's default merges the two.
_ABSENT = "\u0000"


def ddl_statements() -> list[str]:
    statements = [
        f"""
        create table if not exists {MANIFEST_TABLE} (
            batch_id        text        not null,
            table_name      text        not null,
            source_file     text        not null,
            file_found      boolean     not null,
            file_sha256     text,
            file_rows       bigint,
            file_header     text,
            expected_header text        not null,
            loaded          boolean     not null,
            ingest_ts       timestamptz not null,
            primary key (batch_id, table_name)
        )
        """
    ]
    for source in SOURCES:
        columns = ", ".join(f'"{c}" text' for c in source.columns)
        index = source.table.replace(".", "_") + "_batch_idx"
        statements.append(
            f"""
            create table if not exists {source.table} (
                {columns},
                _ingest_ts   timestamptz not null,
                _source_file text        not null,
                _batch_id    text        not null
            )
            """
        )
        statements.append(f"create index if not exists {index} on {source.table} (_batch_id)")
    return statements


def read_raw(spark: SparkSession, path: Path, source: Source) -> DataFrame:
    """Read a raw file with every column as text, keeping blanks apart from NULLs."""
    schema = StructType([StructField(c, StringType(), True) for c in source.columns])
    return (
        spark.read.schema(schema)
        .option("header", True)
        .option("sep", ";")
        .option("quote", '"')
        .option("nullValue", _ABSENT)
        .option("emptyValue", "")
        # A structurally broken row must stop the load, not be patched with NULLs.
        .option("mode", "FAILFAST")
        .csv(str(path))
    )


def load_source(
    spark: SparkSession, settings: Settings, source: Source, batch_id: str, ingest_ts: datetime
) -> dict:
    """Load one file if it is present and well-formed; return its manifest row."""
    path = settings.raw_data_dir / source.file_name
    row = {
        "batch_id": batch_id,
        "table_name": source.table,
        "source_file": source.file_name,
        "file_found": path.is_file(),
        "file_sha256": None,
        "file_rows": None,
        "file_header": None,
        "expected_header": source.header,
        "loaded": False,
        "ingest_ts": ingest_ts,
    }
    if not row["file_found"]:
        print(f"  {source.table}: file {path} not found, nothing loaded")
        return row

    facts = inspect_file(path)
    row.update(file_sha256=facts.sha256, file_rows=facts.rows, file_header=facts.header)
    if facts.header != source.header:
        print(f"  {source.table}: unexpected header, nothing loaded")
        return row

    df = (
        read_raw(spark, path, source)
        .withColumn("_ingest_ts", F.lit(ingest_ts).cast("timestamp"))
        .withColumn("_source_file", F.lit(source.file_name))
        .withColumn("_batch_id", F.lit(batch_id))
    )
    df.write.option("batchsize", 10000).jdbc(
        settings.jdbc_url + "?reWriteBatchedInserts=true",
        source.table,
        mode="append",
        properties=settings.jdbc_properties,
    )
    row["loaded"] = True
    print(f"  {source.table}: loaded from {source.file_name} ({facts.rows} rows in file)")
    return row


def main() -> None:
    batch_id = parse_run_id("Load the raw Berka files into the Bronze layer")
    settings = load_settings()
    ingest_ts = datetime.now(UTC)
    print(f"Bronze load, batch {batch_id}")

    db.execute(settings, ddl_statements())
    # Make the run repeatable: clear anything a previous attempt of this batch left.
    with db.connect(settings) as conn, conn.cursor() as cur:
        for source in SOURCES:
            cur.execute(f"delete from {source.table} where _batch_id = %s", (batch_id,))
        cur.execute(f"delete from {MANIFEST_TABLE} where batch_id = %s", (batch_id,))

    spark = get_spark("bronze_load", settings)
    try:
        manifest = [load_source(spark, settings, s, batch_id, ingest_ts) for s in SOURCES]
    finally:
        spark.stop()

    columns = list(manifest[0])
    with db.connect(settings) as conn, conn.cursor() as cur:
        cur.executemany(
            f"insert into {MANIFEST_TABLE} ({', '.join(columns)}) "
            f"values ({', '.join('%s' for _ in columns)})",
            [tuple(row[c] for c in columns) for row in manifest],
        )
    loaded = sum(1 for row in manifest if row["loaded"])
    print(f"Bronze load finished: {loaded} of {len(SOURCES)} files loaded")


if __name__ == "__main__":
    main()
