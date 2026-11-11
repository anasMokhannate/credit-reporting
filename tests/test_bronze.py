import pytest

from berka_mart.bronze.files import inspect_file
from berka_mart.bronze.load import ddl_statements, read_raw
from berka_mart.bronze.sources import SOURCES, Source
from berka_mart.common.config import load_settings
from berka_mart.common.runs import new_run_id, validate_run_id
from berka_mart.common.spark import get_spark


def test_inspect_file_counts_rows_and_reads_header(tmp_path):
    path = tmp_path / "loan.csv"
    path.write_text('"loan_id";"status"\n1;"A"\n2;"B"\n')

    facts = inspect_file(path)

    assert facts.header == "loan_id;status"
    assert facts.rows == 2
    assert len(facts.sha256) == 64


def test_inspect_file_without_trailing_newline(tmp_path):
    path = tmp_path / "loan.csv"
    path.write_text("loan_id;status\n1;A\n2;B")

    assert inspect_file(path).rows == 2


def test_sources_cover_the_eight_files_and_avoid_reserved_table_name():
    assert len(SOURCES) == 8
    tables = {s.name: s.table for s in SOURCES}
    assert tables["order"] == "bronze.orders"
    assert tables["loan"] == "bronze.loan"


def test_ddl_creates_every_bronze_table_as_text():
    ddl = "\n".join(ddl_statements())
    for source in SOURCES:
        assert f"create table if not exists {source.table}" in ddl
    assert '"A16" text' in ddl


def test_run_id_validation():
    assert validate_run_id(new_run_id())
    assert validate_run_id("manual__2026-11-10T16:00:00+00:00")
    with pytest.raises(ValueError):
        validate_run_id("x'; drop table bronze.loan; --")


def test_read_raw_keeps_blanks_apart_from_nulls(tmp_path, monkeypatch):
    monkeypatch.setenv("WAREHOUSE_PASSWORD", "unused")
    monkeypatch.setenv("SPARK_MASTER", "local[1]")
    source = Source("sample", ("id", "k_symbol", "bank"))
    path = tmp_path / "sample.csv"
    path.write_text('"id";"k_symbol";"bank"\n1;"";\n2;" ";"AB"\n3;"?";"CD"\n')

    spark = get_spark("test_bronze", load_settings())
    try:
        rows = {r["id"]: r for r in read_raw(spark, path, source).collect()}
    finally:
        spark.stop()

    assert rows["1"]["k_symbol"] == ""  # quoted empty string stays a blank
    assert rows["1"]["bank"] is None  # absent value is NULL
    assert rows["2"]["k_symbol"] == " "  # whitespace is not trimmed
    assert rows["3"]["k_symbol"] == "?"  # nothing is cleaned in Bronze
    assert rows["1"]["id"] == "1"  # every column is text
