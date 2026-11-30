
"""EXP-001: Small-file compaction feasibility."""

import json
import platform
import sys
import uuid

from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from time import perf_counter

from pyspark.sql import SparkSession


EXPERIMENT_ID = "EXP-001"

TABLE = "local.lakedoctor.transactions"

BATCH_COUNT = 12
ROWS_PER_BATCH = 10_000
TOTAL_ROWS = BATCH_COUNT * ROWS_PER_BATCH

TARGET_FILE_SIZE = 8 * 1024 * 1024
QUERY_REPETITIONS = 3

ROOT = Path(__file__).resolve().parents[2]

RUN_ID = uuid.uuid4().hex[:12]

WAREHOUSE = (
    ROOT / "warehouse" / "exp001" / RUN_ID
)

RESULT_DIRECTORY = (
    ROOT / "benchmarks" / "results"
)

RESULT_FILE = (
    RESULT_DIRECTORY / f"exp001-{RUN_ID}.json"
)


def create_spark():
    return (
        SparkSession.builder
        .appName("LakeDoctor-EXP-001")
        .master("local[4]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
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
            str(WAREHOUSE),
        )
        .getOrCreate()
    )


def create_table(spark):
    spark.sql("""
        CREATE NAMESPACE IF NOT EXISTS
        local.lakedoctor
    """)

    spark.sql(f"""
        CREATE TABLE {TABLE} (
            transaction_id BIGINT,
            customer_id BIGINT,
            product_id BIGINT,
            event_date DATE,
            amount_cents BIGINT,
            transaction_status STRING
        )
        USING iceberg
        PARTITIONED BY (event_date)
        TBLPROPERTIES (
            'format-version' = '2',
            'write.format.default' = 'parquet',
            'write.target-file-size-bytes' =
                '{TARGET_FILE_SIZE}'
        )
    """)

    print("[PASS] Benchmark table created")


def ingest_data(spark):
    print("\nGenerating fragmented data...")

    start_time = perf_counter()

    for batch in range(BATCH_COUNT):
        start_id = batch * ROWS_PER_BATCH
        end_id = start_id + ROWS_PER_BATCH

        df = (
            spark.range(start_id, end_id)
            .selectExpr(
                "id AS transaction_id",

                """
                CAST(
                    pmod(xxhash64(id), 10000) + 1
                    AS BIGINT
                ) AS customer_id
                """,

                """
                CAST(
                    pmod(xxhash64(id, 5), 1000) + 1
                    AS BIGINT
                ) AS product_id
                """,

                """
                date_add(
                    DATE '2026-01-01',
                    CAST(pmod(id, 4) AS INT)
                ) AS event_date
                """,

                """
                CAST(
                    pmod(xxhash64(id, 7), 100000) + 1
                    AS BIGINT
                ) AS amount_cents
                """,

                """
                CASE
                    WHEN pmod(id, 10) = 0
                        THEN 'REFUNDED'
                    WHEN pmod(id, 10) = 1
                        THEN 'PENDING'
                    ELSE 'COMPLETED'
                END AS transaction_status
                """,
            )
        )

        df.writeTo(TABLE).append()

        print(
            f"[INGEST] Batch {batch + 1:02d}/"
            f"{BATCH_COUNT}: "
            f"{ROWS_PER_BATCH:,} rows"
        )

    duration = perf_counter() - start_time

    actual_rows = spark.table(TABLE).count()

    assert actual_rows == TOTAL_ROWS, (
        f"Expected {TOTAL_ROWS} rows, "
        f"found {actual_rows}"
    )

    print(f"[PASS] Ingested {actual_rows:,} rows")

    return duration


def current_snapshot(spark):
    row = spark.sql(f"""
        SELECT snapshot_id
        FROM {TABLE}.refs
        WHERE name = 'main'
    """).first()

    if row is None:
        raise RuntimeError(
            "Unable to resolve current snapshot"
        )

    return int(row["snapshot_id"])


def collect_metadata(spark):
    rows = spark.sql(f"""
        SELECT
            file_size_in_bytes,
            record_count
        FROM {TABLE}.files
        WHERE content = 0
    """).collect()

    sizes = [
        int(row["file_size_in_bytes"])
        for row in rows
    ]

    if not sizes:
        raise RuntimeError("No data files found")

    partition_rows = spark.sql(f"""
        SELECT
            partition,
            file_count,
            record_count
        FROM {TABLE}.partitions
    """).collect()

    return {
        "snapshot_id": current_snapshot(spark),
        "data_file_count": len(sizes),
        "total_data_bytes": sum(sizes),
        "total_records": sum(
            int(row["record_count"])
            for row in rows
        ),
        "min_file_size_bytes": min(sizes),
        "max_file_size_bytes": max(sizes),
        "mean_file_size_bytes": (
            sum(sizes) / len(sizes)
        ),
        "median_file_size_bytes": median(sizes),
        "files_below_1_mib": sum(
            size < 1024 * 1024
            for size in sizes
        ),
        "partition_count": len(partition_rows),
        "partitions": [
            row.asDict(recursive=True)
            for row in partition_rows
        ],
    }


def print_metadata(label, metadata):
    print(f"\n{'=' * 60}")
    print(label)
    print("=" * 60)

    print(
        "Snapshot ID: "
        f"{metadata['snapshot_id']}"
    )

    print(
        "Data files: "
        f"{metadata['data_file_count']}"
    )

    print(
        "Total records: "
        f"{metadata['total_records']:,}"
    )

    print(
        "Total data MiB: "
        f"{metadata['total_data_bytes'] / 1024**2:.4f}"
    )

    print(
        "Average file KiB: "
        f"{metadata['mean_file_size_bytes'] / 1024:.2f}"
    )

    print(
        "Median file KiB: "
        f"{metadata['median_file_size_bytes'] / 1024:.2f}"
    )

    print(
        "Files below 1 MiB: "
        f"{metadata['files_below_1_mib']}"
    )

    print(
        "Partitions: "
        f"{metadata['partition_count']}"
    )

    for partition in metadata["partitions"]:
        print(partition)


def benchmark_queries(spark):
    queries = {
        "full_scan_aggregation": f"""
            SELECT
                transaction_status,
                COUNT(*) AS row_count,
                SUM(amount_cents) AS revenue
            FROM {TABLE}
            GROUP BY transaction_status
            ORDER BY transaction_status
        """,

        "partition_filtered_aggregation": f"""
            SELECT
                COUNT(*) AS row_count,
                SUM(amount_cents) AS revenue
            FROM {TABLE}
            WHERE event_date = DATE '2026-01-01'
        """,

        "selective_customer_query": f"""
            SELECT
                COUNT(*) AS row_count,
                SUM(amount_cents) AS revenue
            FROM {TABLE}
            WHERE customer_id BETWEEN 100 AND 200
        """,
    }

    spark.catalog.clearCache()

    results = {}

    for name, query in queries.items():

        # Warm-up run, excluded from measurements.
        expected = spark.sql(query).collect()

        timings = []

        for _ in range(QUERY_REPETITIONS):
            start = perf_counter()

            actual = spark.sql(query).collect()

            elapsed = perf_counter() - start

            assert actual == expected

            timings.append(elapsed * 1000)

        results[name] = {
            "repetitions": QUERY_REPETITIONS,
            "latencies_ms": timings,
            "median_latency_ms": median(timings),
            "query_result": [
                row.asDict(recursive=True)
                for row in expected
            ],
        }

        print(
            f"[QUERY] {name}: "
            f"{median(timings):.2f} ms"
        )

    return results


def compact_table(spark):
    print("\nExecuting native Iceberg compaction...")

    start = perf_counter()

    result = spark.sql(f"""
        CALL local.system.rewrite_data_files(
            table => 'lakedoctor.transactions',
            strategy => 'binpack',
            options => map(
                'rewrite-all', 'true',
                'target-file-size-bytes',
                '{TARGET_FILE_SIZE}'
            )
        )
    """).collect()

    duration = perf_counter() - start

    metrics = [
        row.asDict(recursive=True)
        for row in result
    ]

    print(f"Compaction duration: {duration:.2f}s")

    for row in metrics:
        print(row)

    return {
        "duration_seconds": duration,
        "procedure_metrics": metrics,
    }


def validate_equivalence(
    spark,
    before_snapshot,
    after_snapshot,
):
    print("\nValidating logical data equivalence...")

    before = spark.sql(f"""
        SELECT *
        FROM {TABLE}
        VERSION AS OF {before_snapshot}
    """)

    after = spark.sql(f"""
        SELECT *
        FROM {TABLE}
        VERSION AS OF {after_snapshot}
    """)

    schema_equal = before.schema == after.schema

    before_count = before.count()
    after_count = after.count()

    # EXCEPT ALL preserves duplicate multiplicity.
    removed_rows = before.exceptAll(after).count()
    added_rows = after.exceptAll(before).count()

    equivalent = (
        schema_equal
        and before_count == after_count == TOTAL_ROWS
        and removed_rows == 0
        and added_rows == 0
    )

    print(f"Schema equal: {schema_equal}")
    print(f"Rows before: {before_count:,}")
    print(f"Rows after: {after_count:,}")
    print(f"Removed logical rows: {removed_rows}")
    print(f"Added logical rows: {added_rows}")

    if equivalent:
        print("[PASS] Exact logical equivalence")
    else:
        print("[FAIL] Logical equivalence")

    return {
        "schema_equal": schema_equal,
        "before_count": before_count,
        "after_count": after_count,
        "removed_rows": removed_rows,
        "added_rows": added_rows,
        "equivalent": equivalent,
    }


def main():
    RESULT_DIRECTORY.mkdir(
        parents=True,
        exist_ok=True,
    )

    spark = create_spark()

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("=" * 60)
        print("LakeDoctor - EXP-001")
        print("Small-File Compaction Feasibility")
        print("=" * 60)

        print(f"Run ID: {RUN_ID}")
        print(f"Spark version: {spark.version}")
        print(f"Warehouse: {WAREHOUSE}")

        create_table(spark)

        ingestion_seconds = ingest_data(spark)

        before = collect_metadata(spark)
        print_metadata("BEFORE COMPACTION", before)

        print("\nBenchmarking original layout...")
        queries_before = benchmark_queries(spark)

        compaction = compact_table(spark)

        after = collect_metadata(spark)
        print_metadata("AFTER COMPACTION", after)

        print("\nBenchmarking optimized layout...")
        queries_after = benchmark_queries(spark)

        validation = validate_equivalence(
            spark,
            before["snapshot_id"],
            after["snapshot_id"],
        )

        files_removed = (
            before["data_file_count"]
            - after["data_file_count"]
        )

        reduction = (
            files_removed
            / before["data_file_count"]
            * 100
        )

        query_comparison = {}

        for name in queries_before:
            before_ms = queries_before[name][
                "median_latency_ms"
            ]

            after_ms = queries_after[name][
                "median_latency_ms"
            ]

            query_comparison[name] = {
                "before_ms": before_ms,
                "after_ms": after_ms,
                "latency_change_percent": (
                    (after_ms - before_ms)
                    / before_ms * 100
                ),
                "speedup_ratio": before_ms / after_ms,
                "results_equal": (
                    queries_before[name]["query_result"]
                    == queries_after[name]["query_result"]
                ),
            }

        checks = {
            "fragmentation_created": (
                before["data_file_count"]
                > before["partition_count"]
            ),
            "file_count_reduced": files_removed > 0,
            "new_snapshot_created": (
                before["snapshot_id"]
                != after["snapshot_id"]
            ),
            "partition_count_preserved": (
                before["partition_count"]
                == after["partition_count"]
                == 4
            ),
            "logical_data_preserved": (
                validation["equivalent"]
            ),
            "query_results_preserved": all(
                item["results_equal"]
                for item in query_comparison.values()
            ),
        }

        report = {
            "experiment_id": EXPERIMENT_ID,
            "run_id": RUN_ID,
            "timestamp_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "environment": {
                "python": sys.version.split()[0],
                "spark": spark.version,
                "iceberg": "1.12.0",
                "platform": platform.platform(),
                "execution_mode": (
                    spark.sparkContext.master
                ),
            },
            "configuration": {
                "total_rows": TOTAL_ROWS,
                "batch_count": BATCH_COUNT,
                "rows_per_batch": ROWS_PER_BATCH,
                "target_file_size_bytes": (
                    TARGET_FILE_SIZE
                ),
                "warehouse": str(WAREHOUSE),
            },
            "ingestion_seconds": ingestion_seconds,
            "before": before,
            "after": after,
            "compaction": compaction,
            "file_count_reduction_percent": reduction,
            "queries_before": queries_before,
            "queries_after": queries_after,
            "query_comparison": query_comparison,
            "validation": validation,
            "checks": checks,
            "passed": all(checks.values()),
        }

        RESULT_FILE.write_text(
            json.dumps(
                report,
                indent=2,
                default=str,
            ),
            encoding="utf-8",
        )

        print("\n" + "=" * 60)
        print("EXPERIMENT SUMMARY")
        print("=" * 60)

        print(f"Files before: {before['data_file_count']}")
        print(f"Files after: {after['data_file_count']}")
        print(f"File reduction: {reduction:.2f}%")

        print("\nQuery comparison:")

        for name, metrics in query_comparison.items():
            print(
                f"{name}: "
                f"{metrics['before_ms']:.2f} ms -> "
                f"{metrics['after_ms']:.2f} ms"
            )

        print("\nAcceptance checks:")

        for name, passed in checks.items():
            status = "PASS" if passed else "FAIL"
            print(f"[{status}] {name}")

        print(f"\nResults saved to: {RESULT_FILE}")

        assert all(checks.values()), (
            "EXP-001 acceptance checks failed"
        )

        print("\nEXP-001 PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
