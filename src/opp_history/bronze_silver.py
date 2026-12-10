"""Bronze (raw, as received) and silver (typed, validated, deduplicated) layers."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from .lakehouse import Lakehouse
from .model import (API_FIELDS, BRONZE, CLOSED_STAGES, LANDING_PARTS, SILVER_CHANGES,
                    SILVER_QUARANTINE, STAGE_NAMES, TRACKED_COLS)

# Bronze keeps every field as a string: ingestion must never fail on a bad value.
RAW_SCHEMA = StructType([StructField(f, StringType(), True) for f in API_FIELDS])
SF_TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSZ"


def ingest_bronze(lh: Lakehouse, extract_date: str) -> int:
    src = lh.files_path(*LANDING_PARTS, f"extract_date={extract_date}")
    if not lh.path_exists(src):
        raise FileNotFoundError(f"No landing extract for {extract_date}: {src}")
    df = (
        lh.spark.read.schema(RAW_SCHEMA).json(src)
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("extract_date", F.lit(extract_date).cast("date"))
    )
    lh.overwrite_partitions(df, BRONZE, "extract_date")
    return lh.read(BRONZE).filter(F.col("extract_date") == F.lit(extract_date).cast("date")).count()


def _typed(bronze: DataFrame) -> DataFrame:
    c = {api: F.trim(F.col(api)) for api in API_FIELDS}
    return bronze.select(
        c["Id"].alias("opportunity_id"),
        c["Name"].alias("opportunity_name"),
        c["AccountId"].alias("account_id"),
        c["OwnerId"].alias("owner_id"),
        c["StageName"].alias("stage_name"),
        c["Amount"].cast("decimal(18,2)").alias("amount"),
        c["Amount"].alias("_amount_raw"),
        F.upper(c["CurrencyIsoCode"]).alias("currency_code"),
        c["Probability"].cast("int").alias("probability"),
        c["ForecastCategoryName"].alias("forecast_category"),
        F.to_date(c["CloseDate"]).alias("close_date"),
        c["IsClosed"].cast("boolean").alias("is_closed"),
        c["IsWon"].cast("boolean").alias("is_won"),
        c["Type"].alias("opportunity_type"),
        c["LeadSource"].alias("lead_source"),
        F.to_timestamp(c["CreatedDate"], SF_TS_FORMAT).alias("created_ts"),
        F.to_timestamp(c["LastModifiedDate"], SF_TS_FORMAT).alias("last_modified_ts"),
        "extract_date",
        "_source_file",
    )


def _dq_rules() -> dict:
    closed_stage = F.col("stage_name").isin(CLOSED_STAGES)
    return {
        "id_missing_or_malformed": ~F.coalesce(F.col("opportunity_id").rlike("^006[A-Za-z0-9]{15}$"), F.lit(False)),
        "unknown_stage": ~F.coalesce(F.col("stage_name").isin(STAGE_NAMES), F.lit(False)),
        "amount_not_numeric": F.col("_amount_raw").isNotNull() & F.col("amount").isNull(),
        "negative_amount": F.coalesce(F.col("amount") < 0, F.lit(False)),
        "close_date_missing": F.col("close_date").isNull(),
        "last_modified_missing": F.col("last_modified_ts").isNull(),
        "closed_flags_inconsistent": ~F.coalesce(
            (F.col("is_closed") == closed_stage)
            & (F.col("is_won") == (F.col("stage_name") == "Closed Won")),
            F.lit(False),
        ),
    }


def row_hash(cols: list[str]):
    return F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in cols]), 256)


def build_silver(lh: Lakehouse, extract_date: str) -> dict:
    bronze = lh.read(BRONZE).filter(F.col("extract_date") == F.lit(extract_date).cast("date"))
    typed = _typed(bronze)
    rules = _dq_rules()
    checked = typed.withColumn(
        "dq_errors", F.concat_ws(",", *[F.when(cond, F.lit(name)) for name, cond in rules.items()])
    ).cache()

    quarantine = checked.filter(F.col("dq_errors") != "").withColumn("_quarantined_at", F.current_timestamp())
    valid = checked.filter(F.col("dq_errors") == "")

    # Keep one row per opportunity: the latest modification of the extract.
    w = Window.partitionBy("opportunity_id").orderBy(F.col("last_modified_ts").desc(), F.col("_source_file").desc())
    changes = (
        valid.withColumn("_rn", F.row_number().over(w))
        .filter("_rn = 1")
        .drop("_rn", "_amount_raw", "dq_errors")
        .withColumn("row_hash", row_hash(TRACKED_COLS))
    )

    n_valid = valid.count()
    n_quarantine = quarantine.count()
    lh.overwrite_partitions(changes, SILVER_CHANGES, "extract_date")
    if n_quarantine:
        lh.overwrite_partitions(quarantine, SILVER_QUARANTINE, "extract_date")
    n_changes = lh.read(SILVER_CHANGES).filter(F.col("extract_date") == F.lit(extract_date).cast("date")).count()
    checked.unpersist()
    return {
        "silver_valid_rows": n_valid,
        "silver_quarantined_rows": n_quarantine,
        "silver_duplicates_removed": n_valid - n_changes,
        "silver_changes": n_changes,
    }


def read_changes(lh: Lakehouse, extract_date: str) -> DataFrame:
    return lh.read(SILVER_CHANGES).filter(F.col("extract_date") == F.lit(extract_date).cast("date"))
