"""Single place to create the SparkSession used by every task."""
import os

from pyspark.sql import SparkSession


def get_spark(app_name, cores="*", memory="4g"):
    """Return a local SparkSession.

    cores:  number of CPU cores to use ("*" = all of them).
    memory: driver memory; in local mode the driver does all the work.
    """
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(os.environ.get("SPARK_MASTER", f"local[{cores}]"))
        .config("spark.driver.memory", memory)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
