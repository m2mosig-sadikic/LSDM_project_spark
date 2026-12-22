"""Q02: TODO describe the question."""
from pyspark.sql import functions as F

from common.loader import load_table
from common.spark_session import get_spark


def main():
    spark = get_spark("q02")

    # your analysis here

    spark.stop()


if __name__ == "__main__":
    main()
