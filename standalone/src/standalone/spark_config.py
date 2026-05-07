"""Provided plumbing -- Delta-enabled SparkSession factory.

Students do not need to research Spark/Delta config to learn the lab topic.
This file is intentionally complete.
"""

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


def get_spark_session(app_name: str = "shopflow-perf") -> SparkSession:
    """Create a SparkSession configured for Delta Lake (local mode)."""
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "localhost")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()
