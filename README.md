# Day 15 Lab — Spark SQL: Querying Large-Scale Data

## Objective

Query Delta tables using Spark SQL. You will register temp views, run GROUP BY and JOIN queries, capture EXPLAIN plans, optimize tables with OPTIMIZE and ZORDER BY, and probe the interaction between temp views, Delta appends, and `CACHE TABLE`.

## Learning Objectives

By the end of this lab you will be able to (**Bloom's level: Apply -> Analyze**):

1. **Register** a Delta table as a Spark SQL temporary view
2. **Write** GROUP BY queries to compute per-category metrics
3. **Join** a fact table with a dimension table using Spark SQL
4. **Interpret** an EXPLAIN plan and identify scan, filter, and join nodes
5. **Apply** OPTIMIZE and ZORDER BY and verify data is unchanged
6. **Compare** the freshness behaviour of an uncached temp view, a `CACHE TABLE`-backed view, and a Delta append to explain whether a cached snapshot can be invalidated

> No orchestrator variants for this lab. The only remaining orchestrator-backed day in this module is the Day 21 capstone.

## What is provided

- `standalone/src/standalone/pipeline.py` -- function stubs with TODOs (plus `create_orders_delta`, `create_categories_dimension`, and `append_extra_order` already implemented)
- `standalone/src/standalone/spark_config.py` -- Delta-enabled SparkSession factory
- `standalone/src/standalone/data/orders.csv` -- 20 sample orders
- `standalone/src/standalone/data/categories.csv` -- 5-row category dimension
- `standalone/tests/test_spark_sql.py` -- 14 TDD tests (13 task tests + 1 synthesis test)

## Setup

Requires Java 17+. The lab is `standalone/` only; there is no orchestrator or Postgres.

```bash
cd standalone
uv sync --dev
uv run pytest tests/ -v
```

---

## Tasks

### 🟢 Basic (~40 min)

#### Task 0 — Conceptual Warm-Up (No Code)

1. What is the difference between a temporary view and a permanent table in Spark?
2. When does Spark choose a broadcast join vs a shuffle join?
3. What does OPTIMIZE do to a Delta table?

<details>
<summary>Self-check (click after answering)</summary>

1. A temporary view exists only for the SparkSession lifetime. A permanent table is stored in the catalog.
2. Spark broadcasts the smaller table if it is below `spark.sql.autoBroadcastJoinThreshold` (default 10 MB).
3. OPTIMIZE compacts many small files into fewer, larger files to improve read performance.

</details>

#### Task 1 — Register Temp View

Implement `register_temp_view()` in `pipeline.py`.

1. Read the Delta table into a DataFrame
2. Call `createOrReplaceTempView(view_name)`

#### Task 2 — GROUP BY Query

Implement `run_group_by_query()` in `pipeline.py`.

Write a SQL query that computes `order_count`, `total_revenue`, and `avg_order_value` per category.

<details>
<summary>Self-check</summary>

Should return 3 rows (Electronics, Home & Garden, Sports). Total order_count across all categories = 20.

</details>

#### Task 3 — JOIN Query

Implement `run_join_query()` in `pipeline.py`.

1. Create and register the categories dimension
2. JOIN orders with categories on the `category` column

#### Task 4 — EXPLAIN Plan

Implement `get_explain_plan()` in `pipeline.py`.

Capture the query execution plan using `spark.sql(f"EXPLAIN FORMATTED {query}").collect()`.

```bash
uv run pytest tests/ -v
```

---

### 🔴 Advanced (~20 min)

#### Task 5 — OPTIMIZE

Implement `run_optimize()` in `pipeline.py`.

Run `spark.sql(f"OPTIMIZE delta.\`{delta_path}\`")`.

#### Task 6 — ZORDER BY

Implement `run_zorder()` in `pipeline.py`.

Run `spark.sql(f"OPTIMIZE delta.\`{delta_path}\` ZORDER BY ({column})")`.

#### Task 7 — Data Consistency

Implement `read_delta_as_rows()` in `pipeline.py`.

The test verifies that GROUP BY results are identical before and after OPTIMIZE + ZORDER.

<details>
<summary>Self-check</summary>

After OPTIMIZE and ZORDER, the data should still have 20 rows and the same aggregation results. These operations change the physical layout but not the logical data.

</details>

---

### 🟣 Synthesis (~25 min)

#### Task 8 -- Synthesis: Temp view freshness, Delta append, and CACHE TABLE

Implement `count_view_with_cache()` in `pipeline.py`. The provided helper `append_extra_order(spark, delta_path, order_id=...)` writes a single new row to the Delta table.

This task **recombines three lecture primitives** -- temp views, a Delta append (`mode("append")`), and `CACHE TABLE` -- into a scenario the lecture introduces but never walks through.

Steps the function must perform:

1. Register a temp view over `delta_path`. Capture `baseline = SELECT COUNT(*) FROM view`.
2. Append one row to the Delta path. Capture `after_append = SELECT COUNT(*) FROM view` *without* re-registering. Predict the value before you run it.
3. Run `CACHE TABLE view` and force materialisation with one `SELECT`.
4. Append a *second* row to the Delta path.
5. Capture `after_cache = SELECT COUNT(*) FROM view`.
6. `UNCACHE TABLE view` and return all three counts in a dict.

**The question to answer in your lab notes (this is the synthesis):** the lecture's "Check Your Understanding" Q1 implies that `CACHE TABLE` freezes the snapshot. Does it actually freeze when the underlying table is Delta? Compare your three numbers and explain what you observed in terms of the Delta transaction log.

<details>
<summary>Self-check (after running)</summary>

Counts should be `baseline = 20`, `after_append = 21`, `after_cache = 22`.

The third number is the surprise. Spark's cached query plans for a Delta-backed view are tagged with the Delta version they were materialised against. When a new commit lands on the Delta path, the cache key no longer matches the latest version, so Spark transparently re-reads the log and the query returns the up-to-date count.

The practical takeaway: against a Delta source, you do **not** get a frozen snapshot from `CACHE TABLE`. To pin a snapshot, you would need to either (a) collect the rows into a Python list, (b) write a copy to a non-Delta source, or (c) read a specific version via `spark.read.format("delta").option("versionAsOf", N).load(path)`. The lecture's offhand "CACHE TABLE freezes" claim is true for Parquet/JSON but not for the Delta format we are using all module.

</details>

---

### 📝 Reflection

#### Task 9 — Written Reflection: OPTIMIZE vs ZORDER

Your Delta table has 200 small files and queries filter on `WHERE category = 'Electronics'`. In 2-3 sentences, explain whether you should run OPTIMIZE alone, ZORDER BY (category) alone, or both -- and why.

<details>
<summary>Self-check</summary>

Run both. OPTIMIZE compacts the 200 small files into fewer large files, reducing file-open overhead. ZORDER BY (category) colocates rows with the same category within those files, so data-skipping statistics allow Spark to skip files that contain no 'Electronics' rows. Running OPTIMIZE alone reduces file count but does not improve filter selectivity. ZORDER without OPTIMIZE would rewrite files but still leave too many of them.

</details>

---

## Running Tests

```bash
cd standalone && uv run pytest tests/ -v
```

All 14 tests should pass when all tasks (including Task 8 -- Synthesis) are complete.
