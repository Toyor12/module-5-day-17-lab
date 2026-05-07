# Day 17 Lab — Performance Tuning: Partitions, Caching, and Small Files

> :de: [Deutsche Version](README_DE.md)

**Time budget: 1 hour.** Two implementation tasks plus one written synthesis task.

## Objective

Diagnose two of the three lakehouse performance pathologies you saw in lecture: the small-files problem and silently-broken partition pruning. The third (caching) is a pre-read, not a stub.

You will not run a test suite to verify your work. You will **run the pipeline and read the output** — file counts dropping after `OPTIMIZE`, and an empty `PartitionFilters: []` line where a non-empty one belongs. The whole point of this lab is to see the pathology with your own eyes; a green checkmark is not a substitute.

## Learning Objectives

By the end of this lab you will be able to (**Bloom's level: Apply -> Analyze**):

1. **Build** a single diagnostic that combines file count, row count, and read time into a usable signal
2. **Distinguish** working partition pruning from silently-broken pruning by reading the executed plan
3. **Evaluate** a partition-column choice and explain why high cardinality multiplies the small-files problem

## What is provided

- `spark_config.py` — Delta-enabled SparkSession factory (complete, do not modify)
- `pipeline.py` — `_count_parquet_files`, `_count_parquet_files_recursive`, `count_active_files`, `seed_small_files_table`, `seed_partitioned_table`, `seed_orders_table` are provided. Two functions are stubbed: `profile_table` and `pruning_report`.
- `pipeline.py::run_all` — wires the two stubs into a single end-to-end run that prints a before/after view of each problem. This is the visualization you are working towards.

> **Data volume.** The seed defaults match the realistic production pathology: `seed_small_files_table` produces **100,000 rows across 1,000 parquet files** (~100 rows per file); `seed_partitioned_table` produces **100,000 rows across 5 `order_date` partitions**. Both seed in seconds.
>
> **Realistic data via Faker.** `seed_orders_table` (used by the synthesis task) produces 100,000 orders across 500 Faker-generated customer names and 10 product categories, using a small driver-side lookup broadcast-joined with `spark.range` so the bulk row generation stays distributed. Use it when you want realistic strings in `df.show()`; the other two seeds use synthetic ints/floats because Task 1 and Task 2 do not depend on data realism.

## Setup

```bash
cd standalone
uv sync --dev
uv run python -m standalone   # crashes at NotImplementedError -- expected before you start
```

Every time you finish a task, re-run `uv run python -m standalone` and read the output. That is the verification loop.

---

## Task 1 — `profile_table` (~15 min)

Implement `profile_table(spark, path)` to return a single dict with **all four** of:

| key | type | meaning |
|---|---|---|
| `file_count` | int | *active* parquet files (from the Delta log) |
| `row_count` | int | rows in the table |
| `avg_rows_per_file` | float | `row_count / file_count`, or `0.0` if `file_count == 0` |
| `read_time_s` | float | wall-clock seconds for a `read+count` |

The lecture showed `count_parquet_files` and timing as separate concerns. In production you do not have either in isolation: `file_count` alone tells you nothing, `avg_rows_per_file` is the actual small-files signal, and `read_time_s` proves the impact. Your job is to combine them into one diagnostic you would actually run twice — once before, once after `OPTIMIZE`.

> **Use `count_active_files`, NOT `_count_parquet_files_recursive`.** Active files come from the Delta log; the on-disk count does NOT drop after OPTIMIZE because the old files stay until VACUUM runs. Reaching for the wrong helper hides a working OPTIMIZE in production monitoring — and is the kind of mistake that makes someone re-run OPTIMIZE three times before realising it worked the first time.

### How to verify (run, do not test)

```bash
uv run python -m standalone
```

Look for the **Small-files problem** block. You should see something like:

```
Before OPTIMIZE: {'file_count': 1000, 'row_count': 100000, 'avg_rows_per_file': 100.0, 'read_time_s': 2.3...}
After  OPTIMIZE: {'file_count': 1,    'row_count': 100000, 'avg_rows_per_file': 100000.0, 'read_time_s': 0.4...}
-> file_count 1000 -> 1, avg_rows_per_file 100.0 -> 100000.0
```

What you are reading:
- `file_count` must drop dramatically (1000 → small single-digit). If it stays at 1000 you are counting on-disk files — fix the helper choice.
- `row_count` must be unchanged. OPTIMIZE rewrites files, never rows.
- `avg_rows_per_file` must rise by ~3 orders of magnitude. This is the actual small-files signal.
- `read_time_s` should fall (the magnitude varies; the direction is the signal).

---

## Task 2 — `pruning_report` (~15 min)

Implement `pruning_report(spark, path)` to show pruning **working and failing on the same partitioned table**.

The table at `path` is partitioned by `order_date`. Run two filters and capture each executed plan via `df._jdf.queryExecution().executedPlan().toString()`:

1. Partition-column equality: `df.filter(df.order_date == '2026-01-03')`
2. Non-partition-column equality: `df.filter(df.customer_id == 3)`

**Detection — read this carefully.** The naive check `"PartitionFilters: [" in plan` is **wrong**: `"PartitionFilters: ["` is a substring of `"PartitionFilters: []"` because `[` is the same character. Use a regex that requires non-empty bracket contents:

```python
import re
PARTITION_FILTERS_NONEMPTY = re.compile(r"PartitionFilters: \[[^\]]+\]")
is_pruning = PARTITION_FILTERS_NONEMPTY.search(plan) is not None
```

Return:

| key | type | meaning |
|---|---|---|
| `partition_plan` | str | executed plan for the partition-column filter |
| `partition_pruning` | bool | True iff non-empty `PartitionFilters` in `partition_plan` |
| `other_plan` | str | executed plan for the `customer_id` filter |
| `other_pruning` | bool | True iff non-empty `PartitionFilters` in `other_plan` |

The lecture demonstrated only the success case. This task reproduces the most common silent failure mode in production: the table is correctly partitioned and the query is syntactically fine, but the filter column is not the partition column, so every directory gets scanned.

> **Why not `year(order_date)`?** Older docs warn that wrapping the partition column in a function defeats pruning. Modern Spark/Delta is smarter — it pushes those into `PartitionFilters` correctly. The reliably-broken case in current Spark is filtering on a non-partition column.

### How to verify (run, do not test)

Re-run the pipeline:

```bash
uv run python -m standalone
```

Look for the **Partition pruning** block. You should see something like:

```
Filter on order_date (partition column):
  PartitionFilters: [isnotnull(order_date#42), (order_date#42 = 2026-01-03)]
  pruning active: True
Filter on customer_id (NOT a partition column):
  PartitionFilters: []
  pruning active: False  <- silent failure
```

What you are reading:
- The first `PartitionFilters` line has a non-empty list. Spark will only read one partition directory.
- The second `PartitionFilters` line is the empty list `[]`. Spark will scan **every** partition directory even though the query looks fine. This is the silent failure.
- If your `partition_pruning` is False or your `other_pruning` is True, your detection logic is wrong — re-read the regex note above.

---

## :brain: Synthesis Task — Diagnose the wrong partition column (~30 min)

> Recombines **partitioning + executed-plan reading + parquet-file counting** into a diagnostic the lecture does not directly demonstrate. This is the synthesis exercise required by the module's lab conventions.

### Scenario

You inherit an orders pipeline. The team has 500 distinct customers and 10 product categories. A junior engineer proposes partitioning the orders table by `customer_id` "so each customer's data lives in its own folder and queries get faster". You suspect this will *worsen* performance even though pruning is technically active. **Prove it.**

### What to do

Write a script `synthesis.py` (anywhere under `standalone/`) that:

1. Uses the provided `seed_orders_table(spark, path, partition_by=...)` helper (Faker-backed, 100,000 rows across 500 customer names and 10 categories) to write the same dataset twice:
   - `orders_by_customer/` — `partition_by="customer_id"` (high cardinality)
   - `orders_by_category/` — `partition_by="category"` (low cardinality)
2. For each table, calls your `profile_table` and runs a filter on the partition column. Capture the plan and confirm a non-empty `PartitionFilters: [...]` list is present in *both* (pruning works either way — that is not the issue).
3. **Prints** a comparison table with these four numbers per layout:
   - total parquet file count
   - average rows per parquet file
   - whether `PartitionFilters: [...]` is non-empty in the plan
   - read time
4. In a 2–3 sentence docstring at the top of `synthesis.py`, explain **why** partitioning by `customer_id` worsens performance even though pruning is active. Reference the file overhead per directory.

Run it the same way you ran the main pipeline:

```bash
uv run python -m standalone.synthesis    # or however you wire it
```

You are looking for a printed table where the customer-partitioned row has ~10× the file count and a much higher read time.

### Acceptance criteria (self-checked from your printed output)

- The customer-partitioned table has at least 10× more parquet files than the category-partitioned table for the same 100,000 rows.
- Both plans contain a non-empty `PartitionFilters: [...]` list — pruning is *not* the issue, file fragmentation is.
- The conclusion correctly identifies high-cardinality partitioning as a small-files multiplier and recommends either a low-cardinality partition column or no partitioning + `ZORDER` on `customer_id`.

---

## Running the pipeline

```bash
uv run python -m standalone
```

This is the verification loop. Read the printed output: file counts before/after `OPTIMIZE` for Task 1, and the two `PartitionFilters` lines for Task 2.

> A pre-written test suite exists at `tests/test_performance.py` if you want a sanity check (`uv run pytest tests/ -v`), but it is not the point of this lab. The point is reading the diagnostic output the way you would in production. A test that says "PartitionFilters is empty" is not a substitute for *seeing* the empty `[]` in the plan and recognising it as the silent failure mode.

## Hints

- For Task 1, use `count_active_files(spark, path)` — not the on-disk variant.
- For Task 2, use a regex (not a substring `in` check) to distinguish empty from non-empty `PartitionFilters` lists.
- The executed plan is a plain Python string (`._jdf.queryExecution().executedPlan().toString()`); print it once and you'll see the structure.
- The provided `seed_*` functions are intentionally complete. If a task feels like you are duplicating their setup, you are — call them instead.
