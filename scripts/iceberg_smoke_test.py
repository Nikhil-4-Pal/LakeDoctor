
"""Validate Apache Iceberg integration for LakeDoctor."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession


TABLE = "local.lakedoctor.transactions"


def main() -> None:
    with TemporaryDirectory(prefix="lakedoctor-") as directory:
        warehouse = Path(directory) / "warehouse"

        spark = (
            SparkSession.builder
            .appName("LakeDoctor-Iceberg-Smoke-Test")
            .master("local[4]")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.ui.enabled", "false")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions."
                "IcebergSparkSessionExtensions",
            )
            .config(
                "spark.sql.catalog.local",
                "org.apache.iceberg.spark.SparkCatalog",
            )
            .config(
                "spark.sql.catalog.local.type",
                "hadoop",
            )
            .config(
                "spark.sql.catalog.local.warehouse",
                str(warehouse),
            )
            .getOrCreate()
        )

        spark.sparkContext.setLogLevel("ERROR")

        try:
            print("=" * 60)
            print("LakeDoctor - Iceberg Runtime Validation")
            print("=" * 60)

            # Test 1: Create namespace
            spark.sql("""
                CREATE NAMESPACE IF NOT EXISTS
                local.lakedoctor
            """)

            print("[PASS] Iceberg catalog initialization")

            # Test 2: Create Iceberg v2 table
            spark.sql(f"""
                CREATE TABLE {TABLE} (
                    transaction_id BIGINT,
                    customer_id BIGINT,
                    event_date DATE,
                    amount DECIMAL(12, 2)
                )
                USING iceberg
                PARTITIONED BY (event_date)
                TBLPROPERTIES (
                    'format-version' = '2',
                    'write.format.default' = 'parquet'
                )
            """)

            print("[PASS] Iceberg table creation")

            # Test 3: First ingestion batch
            spark.sql(f"""
                INSERT INTO {TABLE} VALUES
                    (1, 101, DATE '2026-01-01', 100.00),
                    (2, 102, DATE '2026-01-01', 200.00)
            """)

            # Second ingestion batch
            spark.sql(f"""
                INSERT INTO {TABLE} VALUES
                    (3, 103, DATE '2026-01-02', 300.00),
                    (4, 104, DATE '2026-01-02', 400.00)
            """)

            print("[PASS] Iceberg data ingestion")

            # Test 4: Logical data correctness
            result = spark.sql(f"""
                SELECT
                    COUNT(*) AS row_count,
                    SUM(amount) AS total_amount
                FROM {TABLE}
            """).first()

            assert result["row_count"] == 4
            assert result["total_amount"] == 1000

            print("[PASS] Iceberg data correctness")

            # Test 5: File-level metadata
            print("\nFile metadata:")

            files = spark.sql(f"""
                SELECT
                    content,
                    file_format,
                    partition,
                    record_count,
                    file_size_in_bytes
                FROM {TABLE}.files
            """)

            files.show(truncate=False)

            data_files = files.filter("content = 0")

            assert data_files.count() >= 2

            records = data_files.groupBy().sum(
                "record_count"
            ).first()[0]

            assert records == 4

            print("[PASS] File-level metadata extraction")

            # Test 6: Partition metadata
            print("\nPartition metadata:")

            partitions = spark.sql(f"""
                SELECT
                    partition,
                    record_count,
                    file_count
                FROM {TABLE}.partitions
            """)

            partitions.show(truncate=False)

            assert partitions.count() == 2

            print("[PASS] Partition metadata extraction")

            # Test 7: Snapshot metadata
            print("\nSnapshot history:")

            snapshots = spark.sql(f"""
                SELECT
                    committed_at,
                    snapshot_id,
                    parent_id,
                    operation
                FROM {TABLE}.snapshots
                ORDER BY committed_at
            """)

            snapshots.show(truncate=False)

            assert snapshots.count() >= 2

            print("[PASS] Snapshot metadata extraction")

            # Test 8: Verify physical table format
            metadata_directory = (
                warehouse
                / "lakedoctor"
                / "transactions"
                / "metadata"
            )

            metadata_files = list(
                metadata_directory.glob("*.metadata.json")
            )

            assert metadata_files

            for metadata_file in metadata_files:
                metadata = json.loads(
                    metadata_file.read_text()
                )
                assert metadata["format-version"] == 2

            print("[PASS] Iceberg format v2 verification")

            print("\n" + "=" * 60)
            print("ALL ICEBERG SMOKE TESTS PASSED")
            print("=" * 60)

        finally:
            spark.stop()


if __name__ == "__main__":
    main()
