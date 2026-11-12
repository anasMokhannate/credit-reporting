"""Which Bronze batch a downstream job works on."""

from berka_mart.bronze.sources import MANIFEST_TABLE
from berka_mart.common import db
from berka_mart.common.config import Settings


def resolve_batch(settings: Settings, run_id: str | None) -> str:
    """Return the batch to process: the given run id, or the latest batch loaded.

    In the pipeline every task receives the run id, so Silver processes the batch
    its own run has just loaded. Run by hand without a run id, it takes the most
    recent batch.
    """
    if run_id is None:
        rows = db.fetch_all(
            settings, f"select batch_id from {MANIFEST_TABLE} order by ingest_ts desc limit 1"
        )
        if not rows:
            raise SystemExit("No Bronze batch found: run the Bronze load first")
        return rows[0]["batch_id"]
    rows = db.fetch_all(
        settings, f"select 1 from {MANIFEST_TABLE} where batch_id = %s limit 1", (run_id,)
    )
    if not rows:
        raise SystemExit(f"No Bronze batch with id {run_id}: run the Bronze load first")
    return run_id
