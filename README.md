# ShopFlow Day 17 — Delta Lake Performance Diagnostics

A PySpark pipeline for diagnosing and resolving common Delta Lake performance problems: the small-files problem and partition pruning failure.

## What This Does

Two diagnostic tools built on top of Delta Lake and Apache Spark:

**`profile_table`** — profiles a Delta table and returns a four-metric diagnostic: active file count (from the Delta transaction log), row count, average rows per file, and read time. The combination of all four gives the full picture needed to detect the small-files problem and confirm OPTIMIZE compaction worked.

**`pruning_report`** — runs two filtered reads on a partitioned Delta table and captures the executed query plan for each. Shows partition pruning firing on a partition column and silently failing on a non-partition column, with no error or warning from Spark.

## Key Finding

CACHE TABLE does NOT freeze a Delta snapshot. After caching a Delta-backed view, a new commit to the Delta path invalidates the cached plan via the transaction-log version tag. Any read after that commit reflects the new row count, not the cached snapshot. To pin a snapshot use versionAsOf in your read options or collect the data to Python before the commit.

## Stack

- Python 3.11
- Apache Spark / PySpark
- Delta Lake
- pytest
- Docker
- GitHub Actions (CI)
- uv (dependency management)

## Project Structure

standalone/
  src/standalone/
    pipeline.py       -- profile_table and pruning_report implementations
    spark_config.py   -- shared SparkSession setup
  tests/
    test_performance.py
  pyproject.toml
Dockerfile.test
docker-compose.yml

## Running Locally

cd standalone
uv sync --dev
uv run pytest tests/ -v

Or via Docker:

docker compose --profile test run --rm test

## CI

GitHub Actions runs the full test suite on every push and pull request via Docker. All 6 tests pass.

## What I Learned

- The difference between on-disk file count and active file count in Delta Lake (filesystem walk vs transaction log)
- Why OPTIMIZE compaction does not reduce the on-disk file count until VACUUM runs
- How partition pruning silently fails on non-partition columns with no exception or warning
- Why CACHE TABLE on a Delta-backed view does not guarantee snapshot isolation
- Production-quality docstring conventions: contracts over instructions

A PySpark pipeline for diagnosing and resolving common Delta Lake performance problems: the small-files problem and partition pruning failure.

## What This Does

Two diagnostic tools built on top of Delta Lake and Apache Spark:

**`profile_table`** — profiles a Delta table and returns a four-metric diagnostic: active file count (from the Delta transaction log), row count, average rows per file, and read time. The combination of all four gives the full picture needed to detect the small-files problem and confirm OPTIMIZE compaction worked.

**`pruning_report`** — runs two filtered reads on a partitioned Delta table and captures the executed query plan for each. Shows partition pruning firing on a partition column and silently failing on a non-partitik

## CI

GitHub Actions runs the full test suite on every push and pull request via Docker. All 6 tests pass.

## What I Learned

- The difference between on-disk file count and active file count in Delta Lake (filesystem walk vs
transaction log)
- Why OPTIMIZE compaction does not reduce the on-disk file count until VACUUM runs
- How partition pruning silently fails on non-partition columns with no exception or warning
- Why CACHE TABLE on a Delta-backed view does not guarantee snapshot isolation
- Production-quality docstring conventions: contracts over instructions
