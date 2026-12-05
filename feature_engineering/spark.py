"""Explicitly bounded local Spark configuration for the laptop experiment."""

from pyspark.sql import SparkSession

SPARK_CONFIG = {
    "master": "local[2]",
    "driver_memory": "1g",
    "executor_memory": "1g",
    "shuffle_partitions": 4,
    "timezone": "UTC",
}


def local_spark_session(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.master(SPARK_CONFIG["master"])
        .appName(app_name)
        .config("spark.driver.memory", SPARK_CONFIG["driver_memory"])
        .config("spark.executor.memory", SPARK_CONFIG["executor_memory"])
        .config("spark.sql.shuffle.partitions", str(SPARK_CONFIG["shuffle_partitions"]))
        .config("spark.sql.session.timeZone", SPARK_CONFIG["timezone"])
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
