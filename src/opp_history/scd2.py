"""SCD Type 2 history of opportunities.

One row per version of an opportunity, valid on [valid_from, valid_to).
A new version is created only when a tracked column changes (row_hash differs).
Re-running the same load date is idempotent: versions created by that load are
removed and versions it closed are re-opened before the load is applied again.
"""
from datetime import date

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .model import ATTRIBUTE_COLS

DIM_COLS = ATTRIBUTE_COLS + [
    "row_hash", "valid_from", "valid_to", "is_current", "version_number", "_load_date", "_closed_load_date",
]


def _finalize(df: DataFrame) -> DataFrame:
    w = Window.partitionBy("opportunity_id").orderBy("valid_from")
    return df.withColumn("version_number", F.row_number().over(w)).select(*DIM_COLS)


def max_load_date(dim: DataFrame | None) -> date | None:
    if dim is None:
        return None
    return dim.agg(F.max("_load_date")).first()[0]


def rollback(dim: DataFrame, load_date: str) -> DataFrame:
    ld = F.lit(load_date).cast("date")
    reopen = F.coalesce(F.col("_closed_load_date") == ld, F.lit(False))
    return (
        dim.filter(F.col("_load_date") != ld)
        .withColumn("valid_to", F.when(reopen, F.lit(None).cast("timestamp")).otherwise(F.col("valid_to")))
        .withColumn("is_current", F.when(reopen, F.lit(True)).otherwise(F.col("is_current")))
        .withColumn("_closed_load_date", F.when(reopen, F.lit(None).cast("date")).otherwise(F.col("_closed_load_date")))
    )


def apply_scd2(dim: DataFrame | None, changes: DataFrame, load_date: str) -> tuple[DataFrame, dict]:
    """Return the new full history table and counters for the run."""
    ld = F.lit(load_date).cast("date")
    incoming = changes.select(*ATTRIBUTE_COLS, "row_hash", F.col("last_modified_ts").alias("valid_from"))

    def as_new_version(df: DataFrame) -> DataFrame:
        return (
            df.withColumn("valid_to", F.lit(None).cast("timestamp"))
            .withColumn("is_current", F.lit(True))
            .withColumn("version_number", F.lit(None).cast("int"))
            .withColumn("_load_date", ld)
            .withColumn("_closed_load_date", F.lit(None).cast("date"))
        )

    if dim is None:
        n = incoming.count()
        return _finalize(as_new_version(incoming)), {"scd2_inserted": n, "scd2_updated": 0,
                                                     "scd2_unchanged": 0, "scd2_stale": 0}

    last = max_load_date(dim)
    if last is not None and last > date.fromisoformat(load_date):
        raise ValueError(
            f"Load date {load_date} is older than the last load ({last}). "
            "Out-of-order loads require a full rebuild (backfill)."
        )

    dim = rollback(dim, load_date)
    history = dim.filter(~F.col("is_current"))
    current = dim.filter(F.col("is_current"))

    d, c = current.alias("d"), incoming.alias("c")
    j = d.join(c, F.col("d.opportunity_id") == F.col("c.opportunity_id"), "full_outer")
    d_id, c_id = F.col("d.opportunity_id"), F.col("c.opportunity_id")
    differs = F.col("c.row_hash") != F.col("d.row_hash")
    newer = F.col("c.valid_from") > F.col("d.valid_from")
    j = j.withColumn(
        "_action",
        F.when(d_id.isNull(), "insert")
        .when(c_id.isNull(), "untouched")
        .when(differs & newer, "update")
        .when(differs, "stale")  # older than the current version: ignored, counted
        .otherwise("unchanged"),
    ).cache()

    d_cols = [F.col(f"d.{x}").alias(x) for x in DIM_COLS]
    kept = j.filter(F.col("_action").isin("untouched", "unchanged", "stale")).select(*d_cols)
    closed = (
        j.filter(F.col("_action") == "update")
        .select(*[F.col(f"d.{x}").alias(x) for x in DIM_COLS if x not in ("valid_to", "is_current", "_closed_load_date")],
                F.col("c.valid_from").alias("valid_to"), F.lit(False).alias("is_current"), ld.alias("_closed_load_date"))
        .select(*DIM_COLS)
    )
    inserted = as_new_version(
        j.filter(F.col("_action").isin("insert", "update"))
        .select(*[F.col(f"c.{x}").alias(x) for x in ATTRIBUTE_COLS + ["row_hash", "valid_from"]])
    ).select(*DIM_COLS)

    counts = {r["_action"]: r["count"] for r in j.groupBy("_action").count().collect()}
    stats = {
        "scd2_inserted": counts.get("insert", 0),
        "scd2_updated": counts.get("update", 0),
        "scd2_unchanged": counts.get("unchanged", 0),
        "scd2_stale": counts.get("stale", 0),
    }
    result = _finalize(history.unionByName(kept).unionByName(closed).unionByName(inserted))
    return result, stats
