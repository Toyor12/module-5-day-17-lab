"""Tests for Day 17 Lab -- Performance Tuning.

Six format-specific tests covering the two implementation tasks. The
synthesis task ("wrong partition column") is a written deliverable and is
intentionally not asserted here.
"""

import os
import shutil

import pytest
from delta.tables import DeltaTable

from standalone.pipeline import (
    profile_table,
    pruning_report,
    seed_partitioned_table,
    seed_small_files_table,
)
from standalone.spark_config import get_spark_session


@pytest.fixture(scope="module")
def spark():
    session = get_spark_session("test-performance")
    yield session
    session.stop()


@pytest.fixture
def tmp_delta_path(tmp_path):
    path = str(tmp_path / "delta_table")
    yield path
    if os.path.exists(path):
        shutil.rmtree(path)


# ── Task 1 -- profile_table ─────────────────────────────────────────


def test_profile_returns_all_four_keys(spark, tmp_delta_path):
    """profile_table must return exactly the four documented keys."""
    seed_small_files_table(spark, tmp_delta_path, n_rows=10)

    p = profile_table(spark, tmp_delta_path)

    assert set(p.keys()) == {"file_count", "row_count", "avg_rows_per_file", "read_time_s"}
    assert p["row_count"] == 10
    assert p["file_count"] >= 10, "Each single-row write should land in its own file"
    assert p["read_time_s"] >= 0


def test_profile_avg_rows_per_file_rises_after_optimize(spark, tmp_delta_path):
    """The avg_rows_per_file metric is the actual small-files signal -- it must
    rise after OPTIMIZE for the same table."""
    seed_small_files_table(spark, tmp_delta_path, n_rows=20)

    before = profile_table(spark, tmp_delta_path)

    DeltaTable.forPath(spark, tmp_delta_path).optimize().executeCompaction()

    after = profile_table(spark, tmp_delta_path)

    assert after["row_count"] == before["row_count"], "OPTIMIZE must preserve row count"
    assert after["file_count"] < before["file_count"], "OPTIMIZE must reduce file count"
    assert after["avg_rows_per_file"] > before["avg_rows_per_file"]


def test_profile_handles_partitioned_layout(spark, tmp_delta_path):
    """File count must be recursive so partitioned tables are counted correctly.

    A non-recursive count would return 0 for a partitioned table because the
    parquet files live under ``order_date=.../`` subdirectories.
    """
    seed_partitioned_table(spark, tmp_delta_path, n_rows=15)

    p = profile_table(spark, tmp_delta_path)

    assert p["row_count"] == 15
    assert p["file_count"] >= 5, "Partitioned write should produce >= one file per partition"


# ── Task 2 -- pruning_report ────────────────────────────────────────


def test_pruning_report_returns_all_four_keys(spark, tmp_delta_path):
    """pruning_report must return exactly the four documented keys."""
    seed_partitioned_table(spark, tmp_delta_path, n_rows=30)

    r = pruning_report(spark, tmp_delta_path)

    assert set(r.keys()) == {
        "partition_plan",
        "partition_pruning",
        "other_plan",
        "other_pruning",
    }
    assert isinstance(r["partition_plan"], str)
    assert isinstance(r["other_plan"], str)


def test_pruning_active_for_partition_column_filter(spark, tmp_delta_path):
    """Equality on the partition column must show a NON-empty PartitionFilters list.

    Note: ``"PartitionFilters: ["`` is a substring of ``"PartitionFilters: []"``,
    so a naive ``in`` check is wrong. The implementation must use a regex
    that requires non-empty bracket contents.
    """
    import re

    seed_partitioned_table(spark, tmp_delta_path, n_rows=30)

    r = pruning_report(spark, tmp_delta_path)

    assert r["partition_pruning"] is True
    assert re.search(r"PartitionFilters: \[[^\]]+\]", r["partition_plan"]) is not None


def test_pruning_breaks_for_non_partition_column_filter(spark, tmp_delta_path):
    """Filtering on ``customer_id`` must NOT prune -- the table is partitioned by ``order_date``.

    This is the most common silent failure mode in production: the table is
    correctly partitioned, the query is syntactically fine, but the filter
    column is not a partition column so every directory is scanned. The
    executed plan shows the empty-list form ``PartitionFilters: []``.
    """
    seed_partitioned_table(spark, tmp_delta_path, n_rows=30)

    r = pruning_report(spark, tmp_delta_path)

    assert r["other_pruning"] is False, (
        "Expected pruning to be inactive for customer_id filter, got plan:\n"
        + r["other_plan"]
    )
    assert "PartitionFilters: []" in r["other_plan"]
