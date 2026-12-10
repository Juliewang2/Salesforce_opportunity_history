"""Gold layer: a star schema ready for Power BI.

- gold_fact_opportunity_snapshot_daily : state of every opportunity on every day
- gold_fact_stage_transition           : one row per stage change, with time spent in the previous stage
- gold_dim_opportunity / gold_dim_date / gold_dim_stage
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .lakehouse import Lakehouse
from .model import (GOLD_DIM_DATE, GOLD_DIM_OPPORTUNITY, GOLD_DIM_STAGE, GOLD_SNAPSHOT, GOLD_TRANSITIONS,
                    SILVER_HISTORY, STAGES)


def daily_snapshot(history: DataFrame, as_of: str) -> DataFrame:
    """Expand SCD2 versions into one row per opportunity per day (last version of each day wins)."""
    v = history.withColumn("effective_date", F.to_date("valid_from")).filter(
        F.col("effective_date") <= F.lit(as_of).cast("date")
    )
    last_of_day = Window.partitionBy("opportunity_id", "effective_date").orderBy(F.col("valid_from").desc())
    v = v.withColumn("_rn", F.row_number().over(last_of_day)).filter("_rn = 1").drop("_rn")
    nxt = Window.partitionBy("opportunity_id").orderBy("effective_date")
    v = v.withColumn("_next", F.lead("effective_date").over(nxt))
    end = F.coalesce(F.date_sub("_next", 1), F.lit(as_of).cast("date"))
    snap = v.withColumn("snapshot_date", F.explode(F.sequence("effective_date", end)))

    by_day = Window.partitionBy("opportunity_id").orderBy("snapshot_date")
    return snap.select(
        "snapshot_date",
        "opportunity_id",
        "account_id",
        "owner_id",
        "stage_name",
        "forecast_category",
        "amount",
        "currency_code",
        "probability",
        (F.col("amount") * F.col("probability") / 100).cast("decimal(18,2)").alias("weighted_amount"),
        "close_date",
        "is_closed",
        "is_won",
        F.datediff("snapshot_date", F.to_date("created_ts")).alias("age_days"),
        F.coalesce(F.col("close_date") > F.lag("close_date").over(by_day), F.lit(False)).alias("close_date_slipped"),
        F.col("version_number").alias("source_version"),
    )


def stage_transitions(history: DataFrame, dim_stage: DataFrame) -> DataFrame:
    w = Window.partitionBy("opportunity_id").orderBy("valid_from", "version_number")
    t = (
        history.withColumn("from_stage", F.lag("stage_name").over(w))
        .filter(F.col("from_stage").isNull() | (F.col("from_stage") != F.col("stage_name")))
        .select(
            "opportunity_id",
            "from_stage",
            F.col("stage_name").alias("to_stage"),
            F.col("valid_from").alias("transition_ts"),
            F.to_date("valid_from").alias("transition_date"),
            F.col("amount").alias("amount_at_transition"),
            "currency_code",
        )
    )
    w2 = Window.partitionBy("opportunity_id").orderBy("transition_ts")
    secs = F.col("transition_ts").cast("long") - F.lag("transition_ts").over(w2).cast("long")
    t = t.withColumn("days_in_from_stage", F.round(secs / 86400.0, 1))
    so = dim_stage.select(F.col("stage_name").alias("_s"), F.col("stage_order").alias("_o"))
    t = (
        t.join(so.withColumnRenamed("_s", "from_stage").withColumnRenamed("_o", "_from_o"), "from_stage", "left")
        .join(so.withColumnRenamed("_s", "to_stage").withColumnRenamed("_o", "_to_o"), "to_stage", "left")
        .withColumn("is_regression", F.coalesce((F.col("_to_o") < F.col("_from_o")) & (F.col("_to_o") <= 5), F.lit(False)))
        .drop("_from_o", "_to_o")
    )
    return t.select("opportunity_id", "from_stage", "to_stage", "transition_ts", "transition_date",
                    "days_in_from_stage", "amount_at_transition", "currency_code", "is_regression")


def dim_date(spark, start, end) -> DataFrame:
    return (
        spark.range(1)
        .select(F.explode(F.sequence(F.lit(start).cast("date"), F.lit(end).cast("date"))).alias("date"))
        .select(
            "date",
            F.year("date").alias("year"),
            F.quarter("date").alias("quarter"),
            F.month("date").alias("month"),
            F.date_format("date", "yyyy-MM").alias("year_month"),
            F.weekofyear("date").alias("iso_week"),
            (F.dayofweek("date").isin(1, 7)).alias("is_weekend"),
        )
    )


def build_gold(lh: Lakehouse, as_of: str) -> dict:
    spark = lh.spark
    history = lh.read(SILVER_HISTORY).cache()

    stage = spark.createDataFrame(
        STAGES, "stage_name string, stage_order int, default_probability int, forecast_category string, "
                "is_closed boolean, is_won boolean"
    )
    snapshot = daily_snapshot(history, as_of)
    transitions = stage_transitions(history, stage)
    current = history.filter("is_current").select(
        "opportunity_id", "opportunity_name", "account_id", "owner_id", "opportunity_type", "lead_source",
        F.to_date("created_ts").alias("created_date"),
        F.col("stage_name").alias("current_stage"),
        F.col("version_number").alias("version_count"),
    )
    first_day = history.agg(F.min(F.to_date("valid_from"))).first()[0]

    lh.overwrite(snapshot, GOLD_SNAPSHOT)
    lh.overwrite(transitions, GOLD_TRANSITIONS)
    lh.overwrite(current, GOLD_DIM_OPPORTUNITY)
    lh.overwrite(stage, GOLD_DIM_STAGE)
    lh.overwrite(dim_date(spark, first_day, as_of), GOLD_DIM_DATE)
    history.unpersist()
    return {"gold_snapshot_rows": lh.read(GOLD_SNAPSHOT).count(),
            "gold_transition_rows": lh.read(GOLD_TRANSITIONS).count()}
