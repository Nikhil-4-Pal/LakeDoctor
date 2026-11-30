
"""Validate the local Spark runtime for LakeDoctor."""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("LakeDoctor-Spark-Smoke-Test")
        .master("local[4]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("=" * 60)
        print("LakeDoctor - Spark Runtime Validation")
        print("=" * 60)

        print(f"Python version: {sys.version.split()[0]}")
        print(f"Spark version: {spark.version}")
        print(f"Execution mode: {spark.sparkContext.master}")

        # Test 1: DataFrame execution
        df = spark.range(100_000)
        row_count = df.count()

        assert row_count == 100_000
        print("[PASS] DataFrame execution")

        # Test 2: Distributed aggregation
        total = df.agg(F.sum("id")).first()[0]

        expected_total = sum(range(100_000))
        assert total == expected_total
        print("[PASS] Distributed aggregation")

        # Test 3: Spark SQL execution
        df.createOrReplaceTempView("transactions")

        result = spark.sql("""
            SELECT COUNT(*) AS total_records
            FROM transactions
            WHERE id >= 50000
        """).first()[0]

        assert result == 50_000
        print("[PASS] Spark SQL execution")

        # Test 4: Python worker execution
        worker_count = (
            spark.sparkContext
            .parallelize(range(100), 4)
            .map(lambda x: x + 1)
            .sum()
        )

        assert worker_count == 5050
        print("[PASS] Python worker execution")

        print("=" * 60)
        print("ALL SPARK SMOKE TESTS PASSED")
        print("=" * 60)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
