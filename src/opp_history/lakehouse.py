"""Thin storage layer mimicking a Microsoft Fabric Lakehouse (Files/ + Tables/).

Locally, tables are stored as Parquet. On Fabric, set TABLE_FORMAT=delta and
point `root` at the Lakehouse; the rest of the pipeline is unchanged.
"""
import os
import uuid

from pyspark.sql import DataFrame, SparkSession


class Lakehouse:
    def __init__(self, spark: SparkSession, root: str, fmt: str | None = None):
        self.spark = spark
        self.root = str(root).rstrip("/")
        self.fmt = (fmt or os.getenv("TABLE_FORMAT", "parquet")).lower()
        if self.fmt not in ("parquet", "delta"):
            raise ValueError(f"Unsupported table format: {self.fmt}")

    # ---- paths -------------------------------------------------------------
    def table_path(self, name: str) -> str:
        return f"{self.root}/Tables/{name}"

    def files_path(self, *parts: str) -> str:
        return "/".join([self.root, "Files", *parts])

    # ---- Hadoop FS helpers (work for local paths and abfss:// alike) -------
    def _fs(self, path: str):
        jvm = self.spark._jvm
        p = jvm.org.apache.hadoop.fs.Path(path)
        return p.getFileSystem(self.spark._jsc.hadoopConfiguration()), p

    def path_exists(self, path: str) -> bool:
        fs, p = self._fs(path)
        return fs.exists(p)

    def list_dirs(self, path: str) -> list[str]:
        fs, p = self._fs(path)
        if not fs.exists(p):
            return []
        return sorted(s.getPath().getName() for s in fs.listStatus(p) if s.isDirectory())

    # ---- tables ------------------------------------------------------------
    def exists(self, name: str) -> bool:
        return self.path_exists(self.table_path(name))

    def read(self, name: str) -> DataFrame:
        path = self.table_path(name)
        if self.fmt == "delta":
            return self.spark.read.format("delta").load(path)
        return self.spark.read.parquet(path)

    def overwrite(self, df: DataFrame, name: str, partition_by: list[str] | None = None) -> None:
        """Replace a whole table. Safe even if `df` is derived from the same table."""
        path = self.table_path(name)
        if self.fmt == "delta":
            # Delta's snapshot isolation allows reading and overwriting the same table.
            w = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
            if partition_by:
                w = w.partitionBy(*partition_by)
            w.save(path)
            return
        # Parquet has no transactions: write to a staging folder, then swap.
        staging = f"{path}__staging_{uuid.uuid4().hex[:8]}"
        w = df.write.mode("overwrite")
        if partition_by:
            w = w.partitionBy(*partition_by)
        w.parquet(staging)
        fs, p = self._fs(path)
        _, s = self._fs(staging)
        if fs.exists(p):
            fs.delete(p, True)
        fs.rename(s, p)
        self.spark.catalog.clearCache()

    def overwrite_partitions(self, df: DataFrame, name: str, partition_col: str) -> None:
        """Idempotent load: only the partitions present in `df` are replaced."""
        w = (
            df.write.mode("overwrite")
            .option("partitionOverwriteMode", "dynamic")
            .partitionBy(partition_col)
        )
        if self.fmt == "delta":
            w.format("delta").save(self.table_path(name))
        else:
            w.parquet(self.table_path(name))
