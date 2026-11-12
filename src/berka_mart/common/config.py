"""Runtime settings, read from environment variables.

The same code runs from the local .venv (settings from .env, exported by the
Makefile) and inside the Airflow container (settings from docker-compose.yml).
"""

import os
from dataclasses import dataclass
from pathlib import Path

SCHEMAS = ("ref", "bronze", "silver", "gold", "reports", "dq")


@dataclass(frozen=True)
class Settings:
    warehouse_host: str
    warehouse_port: int
    warehouse_db: str
    warehouse_user: str
    warehouse_password: str
    raw_data_dir: Path
    reference_dir: Path
    dq_reports_dir: Path
    spark_master: str
    spark_driver_memory: str
    spark_jdbc_jar: str | None

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.warehouse_host}:{self.warehouse_port}/{self.warehouse_db}"

    @property
    def jdbc_properties(self) -> dict[str, str]:
        return {
            "user": self.warehouse_user,
            "password": self.warehouse_password,
            "driver": "org.postgresql.Driver",
        }

    @property
    def sqlalchemy_url(self) -> str:
        return (
            f"postgresql+psycopg2://{self.warehouse_user}:{self.warehouse_password}"
            f"@{self.warehouse_host}:{self.warehouse_port}/{self.warehouse_db}"
        )


def load_settings() -> Settings:
    env = os.environ
    return Settings(
        warehouse_host=env.get("WAREHOUSE_HOST", "localhost"),
        warehouse_port=int(env.get("WAREHOUSE_PORT", "5433")),
        warehouse_db=env.get("WAREHOUSE_DB", "berka"),
        warehouse_user=env.get("WAREHOUSE_USER", "berka"),
        warehouse_password=env["WAREHOUSE_PASSWORD"],
        raw_data_dir=Path(env.get("RAW_DATA_DIR", "data/raw")),
        reference_dir=Path(env.get("REFERENCE_DIR", "reference")),
        dq_reports_dir=Path(env.get("DQ_REPORTS_DIR", "dq_reports")),
        spark_master=env.get("SPARK_MASTER", "local[*]"),
        spark_driver_memory=env.get("SPARK_DRIVER_MEMORY", "2g"),
        spark_jdbc_jar=env.get("SPARK_JDBC_JAR") or None,
    )
