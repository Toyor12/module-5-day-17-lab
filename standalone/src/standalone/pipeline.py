"""Spark SQL pipeline for the ShopFlow Day 17 lab.

Covers small-files diagnostics, OPTIMIZE compaction, and partition pruning
reporting on Delta tables. Two tasks are implemented:

  profile_table   -- Task 1: diagnostic profile of a Delta table
  pruning_report  -- Task 2: partition pruning working and failing on the same table

Provided helpers (do not modify):
  _count_parquet_files
  _count_parquet_files_recursive
  count_active_files
  seed_small_files_table
  seed_orders_table
  seed_partitioned_table
"""

import logging
import os
import re
import shutil
import time
from pathlib import Path

from pyspark.sql import SparkSession
from delta.tables import DeltaTable

from standalone.spark_config import get_spark_session

logger = logging.getLogger(__name__)

DELTA_PATH = "/tmp/shopflow_perf/small_files_table"
PARTITIONED_PATH = "/tmp/shopflow_perf/partitioned_table"

# Matches a non-empty PartitionFilters clause in an executed query plan.
# Used in pruning_report to detect whether partition pruning fired.
_PARTITION_FILTERS_NONEMPTY = re.compile(r"PartitionFilters: \[[^\]]+\]")


# ── Provided plumbing ─────────────────────────────────────────────────


def _count_parquet_files(path: str) -> int:
    """Return the number of .parquet files at the top level of a Delta directory.

    Returns 0 if the path does not exist. For partitioned tables, walk
    subdirectories yourself in your task code.
    """
    if not os.path.exists(path):
        return 0
    return sum(1 for f in os.listdir(path) if f.endswith(".parquet"))


def _count_parquet_files_recursive(path: str) -> int:
    """Return the total on-disk parquet count, including soft-deleted files.

    Useful for comparing two fresh tables where no OPTIMIZE has run yet.
    NOT the right measure post-OPTIMIZE: OPTIMIZE rewrites data into new
    files but leaves the old files on disk until VACUUM runs. For
    active-file counting use :func:`count_active_files` instead.
    """
    if not os.path.exists(path):
        return 0
    total = 0
    for root, _dirs, files in os.walk(path):
        total += sum(1 for f in files if f.endswith(".parquet"))
    return total


def count_active_files(spark: SparkSession, path: str) -> int:
    """Return the number of currently active parquet files in a Delta table.

    Reads from the Delta transaction log via DESCRIBE DETAIL rather than
    listing the filesystem. This is the production-correct measure: the
    active file count drops after OPTIMIZE because OPTIMIZE replaces the
    active file set, even though the old files remain on disk until VACUUM.
    """
    if not os.path.exists(path):
        return 0
    detail = DeltaTable.forPath(spark, path).detail().select("numFiles").first()
    return int(detail[0]) if detail is not None else 0


def seed_small_files_table(
    spark: SparkSession,
    path: str,
    n_rows: int = 100_000,
    n_files: int | None = None,
) -> None:
    """Seed a Delta table that exhibits the small-files problem.

    Default: 100,000 rows distributed across 1,000 parquet files (~100 rows
    per file). That is the realistic production pathology -- the lecture's
    per-event sensor write pattern produces exactly this shape over time,
    just slower. Tests pass smaller n_rows to keep fixtures fast.

    Uses repartitionByRange on order_id to guarantee n_files non-empty
    parquet files. Plain repartition(N) uses hash partitioning, which
    collides on small inputs and produces fewer partitions than requested;
    range partitioning gives an even split of the contiguous id range.
    """
    if n_files is None:
        n_files = min(n_rows, 1_000) if n_rows > 0 else 1
    if n_files < 1:
        n_files = 1

    if os.path.exists(path):
        shutil.rmtree(path)

    df = (
        spark.range(n_rows)
        .selectExpr(
            "id as order_id",
            "cast(id % 7 as long) as customer_id",
            "cast((id + 1) * 10 as double) as price",
            "'2026-01-01' as order_date",
        )
        .repartitionByRange(n_files, "order_id")
    )
    df.write.format("delta").mode("overwrite").save(path)


def seed_orders_table(
    spark: SparkSession,
    path: str,
    n_rows: int = 100_000,
    n_customers: int = 500,
    n_categories: int = 10,
    partition_by: str | None = None,
    seed: int = 42,
) -> None:
    """Seed a realistic orders Delta table for the synthesis task.

    Generates n_rows orders distributed across n_customers distinct customer
    names and n_categories distinct product categories. Names are produced by
    Faker on the driver (a one-time ~500-row lookup table); bulk row generation
    is distributed via spark.range. Stays fast at 100k+ rows while giving
    realistic-looking strings on inspection.

    Pass partition_by="customer_id" (high cardinality) or
    partition_by="category" (low cardinality) to write a partitioned layout.
    None writes an unpartitioned table.

    Schema: order_id, customer_id (string name), category (string),
    price (double), order_date (string).
    """
    from faker import Faker
    from pyspark.sql.functions import broadcast, expr

    if os.path.exists(path):
        shutil.rmtree(path)

    fake = Faker()
    Faker.seed(seed)

    customer_lookup = spark.createDataFrame(
        [(i, fake.unique.name()) for i in range(n_customers)],
        schema=["customer_idx", "customer_id"],
    )
    category_lookup = spark.createDataFrame(
        [
            (i, name)
            for i, name in enumerate(
                ["Electronics", "Books", "Clothing", "Home", "Toys",
                 "Sports", "Beauty", "Grocery", "Automotive", "Garden"][:n_categories]
            )
        ],
        schema=["category_idx", "category"],
    )

    orders = (
        spark.range(n_rows)
        .selectExpr(
            "id as order_id",
            f"cast(id % {n_customers} as long) as customer_idx",
            f"cast(id % {n_categories} as long) as category_idx",
            "cast((id % 1000 + 1) * 1.99 as double) as price",
            "concat('2026-01-0', cast((id % 5) + 1 as string)) as order_date",
        )
        .join(broadcast(customer_lookup), "customer_idx")
        .join(broadcast(category_lookup), "category_idx")
        .selectExpr(
            "order_id", "customer_id", "category", "price", "order_date"
        )
    )

    writer = orders.write.format("delta").mode("overwrite")
    if partition_by is not None:
        writer = writer.partitionBy(partition_by)
    writer.save(path)


def seed_partitioned_table(
    spark: SparkSession, path: str, n_rows: int = 100_000
) -> None:
    """Seed a Delta table partitioned by order_date (5 distinct dates).

    Default 100,000 rows distributed across 5 order_date partitions
    (~20,000 rows each) via a single bulk write. Fast to seed; gives the
    pruning experiments enough volume that read-time differences are
    measurable. Tests pass smaller n_rows to keep fixtures fast.
    """
    if os.path.exists(path):
        shutil.rmtree(path)

    df = spark.range(n_rows).selectExpr(
        "id as order_id",
        "cast(id % 7 as long) as customer_id",
        "cast((id + 1) * 10 as double) as price",
        "concat('2026-01-0', cast((id % 5) + 1 as string)) as order_date",
    )
    df.write.format("delta").partitionBy("order_date").mode("overwrite").save(path)


# ── Task 1 ────────────────────────────────────────────────────────────


def profile_table(spark: SparkSession, path: str) -> dict:
    """Return a diagnostic profile of the Delta table at path.

    Keys returned:
      file_count         int   -- number of active parquet files (from Delta log)
      row_count          int   -- total number of rows in the table
      avg_rows_per_file  float -- row_count / file_count; 0.0 if file_count == 0
      read_time_s        float -- wall-clock seconds to read and count the table

    All four metrics together give the complete picture: file_count alone is
    meaningless; avg_rows_per_file is the small-files signal; read_time_s
    confirms the performance impact; row_count proves no data was lost when
    comparing before and after OPTIMIZE.

    Uses count_active_files (reads the Delta transaction log) rather than
    _count_parquet_files_recursive (walks the filesystem). The filesystem
    count does not drop after OPTIMIZE because old files remain on disk
    until VACUUM runs -- using it would hide a working compaction in
    production monitoring.

    NOTE: CACHE TABLE does NOT freeze a Delta snapshot. After caching a
    Delta-backed view, a new commit to the Delta path invalidates the
    cached plan via the transaction-log version tag. Any read after that
    commit reflects the new row count, not the cached snapshot. To pin a
    snapshot, use versionAsOf in your read options or collect the data to
    Python before the commit.
    """
    file_count = count_active_files(spark, path)

    start = time.time()
    row_count = spark.read.format("delta").load(path).count()
    read_time_s = time.time() - start

    avg_rows_per_file = row_count / file_count if file_count > 0 else 0.0

    return {
        "file_count": file_count,
        "row_count": row_count,
        "avg_rows_per_file": float(avg_rows_per_file),
        "read_time_s": read_time_s,
    }


# ── Task 2 ────────────────────────────────────────────────────────────


def pruning_report(spark: SparkSession, path: str) -> dict:
    """Return a pruning comparison for the partitioned Delta table at path.

    Runs two filtered reads on the same table and captures the executed query
    plan for each. The caller can use the returned plans to confirm when
    partition pruning fires and when it silently does not.

    Keys returned:
      partition_plan     str  -- executed plan for a filter on the partition column
      partition_pruning  bool -- True if PartitionFilters is non-empty in that plan
      other_plan         str  -- executed plan for a filter on a non-partition column
      other_pruning      bool -- True if PartitionFilters is non-empty in that plan

    Expected behaviour: partition_pruning is True (Spark skips irrelevant
    partitions); other_pruning is False (Spark reads all partitions silently,
    no error or warning). The silent failure on non-partition columns is the
    key lesson -- there is no exception, just a full scan.
    """
    df = spark.read.format("delta").load(path)

    # Filter on partition column -- pruning should fire
    df_partition = df.filter(df.order_date == "2026-01-03")
    df_partition.count()
    partition_plan = df_partition._jdf.queryExecution().executedPlan().toString()
    partition_pruning = _PARTITION_FILTERS_NONEMPTY.search(partition_plan) is not None

    # Filter on non-partition column -- pruning silently does not fire
    df_other = df.filter(df.customer_id == 3)
    df_other.count()
    other_plan = df_other._jdf.queryExecution().executedPlan().toString()
    other_pruning = _PARTITION_FILTERS_NONEMPTY.search(other_plan) is not None

    return {
        "partition_plan": partition_plan,
        "partition_pruning": partition_pruning,
        "other_plan": other_plan,
        "other_pruning": other_pruning,
    }


# ── Entry point ───────────────────────────────────────────────────────


def _extract_partition_filters_line(plan: str) -> str:
    """Return the first PartitionFilters: [...] line of plan.

    Returns a placeholder string if no such line is present.
    """
    for line in plan.splitlines():
        stripped = line.strip()
        if "PartitionFilters" in stripped:
            return stripped
    return "PartitionFilters: <not present in plan>"


def run_all() -> None:
    """Run both diagnostics end-to-end. Used by python -m standalone.

    Prints a side-by-side view of each problem so the pathology is visible
    in output, not just as a boolean. Compare file_count and read_time_s
    before and after OPTIMIZE; compare the two PartitionFilters lines to
    see pruning silently fail on the non-partition column.
    """
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    spark = get_spark_session()

    print("\n" + "=" * 64)
    print("Small-files problem  (Task 1)")
    print("=" * 64)
    seed_small_files_table(spark, DELTA_PATH)
    before = profile_table(spark, DELTA_PATH)
    print(f"Before OPTIMIZE: {before}")

    DeltaTable.forPath(spark, DELTA_PATH).optimize().executeCompaction()
    after = profile_table(spark, DELTA_PATH)
    print(f"After  OPTIMIZE: {after}")
    print(
        f"-> file_count {before['file_count']} -> {after['file_count']}, "
        f"avg_rows_per_file {before['avg_rows_per_file']:.1f} -> {after['avg_rows_per_file']:.1f}"
    )

    print("\n" + "=" * 64)
    print("Partition pruning  (Task 2)")
    print("=" * 64)
    seed_partitioned_table(spark, PARTITIONED_PATH)
    report = pruning_report(spark, PARTITIONED_PATH)
    print("Filter on order_date (partition column):")
    print(f"  {_extract_partition_filters_line(report['partition_plan'])}")
    print(f"  pruning active: {report['partition_pruning']}")
    print("Filter on customer_id (NOT a partition column):")
    print(f"  {_extract_partition_filters_line(report['other_plan'])}")
    print(f"  pruning active: {report['other_pruning']}  <- silent failure")
    print()

    spark.stop()