"""EXP-002: Measure file-level pruning after a native Iceberg sort rewrite.

Run with spark-submit and the same Iceberg runtime as EXP-001.
All writes are confined to a new local experiment warehouse.
"""
import json
import platform
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from time import perf_counter

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
RUN_ID = uuid.uuid4().hex[:12]
WAREHOUSE = ROOT / "warehouse" / "exp002" / RUN_ID
RESULT = ROOT / "benchmarks" / "results" / f"exp002-{RUN_ID}.json"
TABLE = "local.lakedoctor.transactions"
ROWS = 500_000
BATCHES = 8
TARGET = 1024 * 1024
REPETITIONS = 5
PREDICATES = {"narrow": (100, 200), "medium": (5000, 6000)}


def make_spark():
    return (
        SparkSession.builder.appName("LakeDoctor-EXP-002")
        .master("local[4]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", str(WAREHOUSE))
        .getOrCreate()
    )


def snapshot(spark):
    return int(spark.sql(
        f"SELECT snapshot_id FROM {TABLE}.refs WHERE name = 'main'"
    ).first()[0])


def create_data(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.lakedoctor")
    spark.sql(f"""
        CREATE TABLE {TABLE} (
            transaction_id BIGINT,
            customer_id BIGINT,
            amount_cents BIGINT,
            payload STRING
        ) USING iceberg
        TBLPROPERTIES (
            'format-version' = '2',
            'write.format.default' = 'parquet',
            'write.target-file-size-bytes' = '{TARGET}',
            'write.metadata.metrics.column.customer_id' = 'full'
        )
    """)
    for batch in range(BATCHES):
        size = ROWS // BATCHES
        (spark.range(batch * size, (batch + 1) * size)
         .selectExpr(
             "id AS transaction_id",
             "pmod(xxhash64(id), 10000) + 1 AS customer_id",
             "pmod(xxhash64(id, 7), 100000) + 1 AS amount_cents",
             "sha2(CAST(id AS STRING), 256) AS payload",
         ).writeTo(TABLE).append())
        print(f"[INGEST] {batch + 1}/{BATCHES}")
    assert spark.table(TABLE).count() == ROWS


def rewrite(spark, strategy):
    order = ", sort_order => 'customer_id ASC NULLS FIRST'" if strategy == "sort" else ""
    start = perf_counter()
    rows = spark.sql(f"""
        CALL local.system.rewrite_data_files(
            table => 'lakedoctor.transactions',
            strategy => '{strategy}' {order},
            options => map(
                'rewrite-all', 'true',
                'target-file-size-bytes', '{TARGET}'
            )
        )
    """).collect()
    spark.catalog.refreshTable(TABLE)
    metrics = [r.asDict(recursive=True) for r in rows]
    assert all(r.get("failed_data_files_count", 0) == 0 for r in metrics)
    return {"seconds": perf_counter() - start, "procedure_metrics": metrics}


def observe(spark):
    files = [r.asDict() for r in spark.sql(f"""
        SELECT file_size_in_bytes AS bytes, record_count AS records,
               readable_metrics.customer_id.lower_bound AS lo,
               readable_metrics.customer_id.upper_bound AS hi
        FROM {TABLE}.files WHERE content = 0
    """).collect()]
    assert files
    total = sum(f["bytes"] for f in files)
    candidates = {}
    for name, (lo, hi) in PREDICATES.items():
        # Missing bounds must not be interpreted as evidence for skipping.
        touched = [f for f in files if f["lo"] is None or f["hi"] is None
                   or (f["lo"] <= hi and f["hi"] >= lo)]
        nbytes = sum(f["bytes"] for f in touched)
        candidates[name] = {
            "predicate": [lo, hi],
            "candidate_files": len(touched),
            "candidate_full_file_bytes": nbytes,
            "file_byte_fraction": nbytes / total,
        }
    return {
        "snapshot_id": snapshot(spark),
        "files": len(files),
        "bytes": total,
        "records": sum(f["records"] for f in files),
        "missing_bounds": sum(f["lo"] is None or f["hi"] is None for f in files),
        "file_metadata": files,
        "candidate_estimates": candidates,
    }

def query(spark, snap, predicate=None):
    where = "" if predicate is None else f" WHERE customer_id BETWEEN {predicate[0]} AND {predicate[1]}"
    return spark.sql(f"""
        SELECT COUNT(*) AS row_count, SUM(amount_cents) AS total_amount
        FROM {TABLE} VERSION AS OF {snap} {where}
    """).first().asDict()


def benchmark(spark, base, sorted_snap):
    results = {}
    for name, predicate in {"full_scan": None, **PREDICATES}.items():
        expected = {s: query(spark, s, predicate) for s in (base, sorted_snap)}
        assert expected[base] == expected[sorted_snap]
        timings = {base: [], sorted_snap: []}
        # Alternate order to reduce systematic warm-up bias. Not a cold-cache test.
        for i in range(REPETITIONS):
            order = (base, sorted_snap) if i % 2 == 0 else (sorted_snap, base)
            for s in order:
                start = perf_counter()
                actual = query(spark, s, predicate)
                elapsed = (perf_counter() - start) * 1000
                assert actual == expected[s]
                timings[s].append(elapsed)
        results[name] = {
            "binpack_ms": timings[base],
            "sort_ms": timings[sorted_snap],
            "binpack_median_ms": median(timings[base]),
            "sort_median_ms": median(timings[sorted_snap]),
            "query_result": expected[base],
        }
    return results


def compare(spark, a, b):
    left = spark.sql(f"SELECT * FROM {TABLE} VERSION AS OF {a}")
    right = spark.sql(f"SELECT * FROM {TABLE} VERSION AS OF {b}")
    return {
        "schema_equal": left.schema == right.schema,
        "before_count": left.count(),
        "after_count": right.count(),
        "removed_rows": left.exceptAll(right).count(),
        "added_rows": right.exceptAll(left).count(),
    }


def main():
    RESULT.parent.mkdir(parents=True, exist_ok=True)
    spark = make_spark()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        print(f"EXP-002 | {RUN_ID} | {WAREHOUSE}")
        create_data(spark)
        original = observe(spark)
        binpack = rewrite(spark, "binpack")
        baseline = observe(spark)
        sort = rewrite(spark, "sort")
        sorted_layout = observe(spark)
        a, b, c = (x["snapshot_id"] for x in (original, baseline, sorted_layout))
        checks1 = compare(spark, a, b)
        checks2 = compare(spark, b, c)
        timings = benchmark(spark, b, c)
        def equivalent(check):
            return (check["schema_equal"] and
                    check["before_count"] == check["after_count"] == ROWS and
                    check["removed_rows"] == check["added_rows"] == 0)

        checks = {
            "new_snapshots": len({a, b, c}) == 3,
            "multiple_files_in_both_layouts": min(baseline["files"], sorted_layout["files"]) > 1,
            "complete_customer_bounds": baseline["missing_bounds"] == sorted_layout["missing_bounds"] == 0,
            "binpack_logical_equivalence": equivalent(checks1),
            "sort_logical_equivalence": equivalent(checks2),
        }
        effects = {}
        for name in PREDICATES:
            x = baseline["candidate_estimates"][name]
            y = sorted_layout["candidate_estimates"][name]
            effects[name] = {
                "binpack_candidate_files": x["candidate_files"],
                "sort_candidate_files": y["candidate_files"],
                "binpack_candidate_bytes": x["candidate_full_file_bytes"],
                "sort_candidate_bytes": y["candidate_full_file_bytes"],
                "candidate_byte_reduction_percent": (
                    100 * (1 - y["candidate_full_file_bytes"] / x["candidate_full_file_bytes"])
                    if x["candidate_full_file_bytes"] else None
                ),
            }
        report = {
            "experiment_id": "EXP-002", "run_id": RUN_ID,
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "environment": {"python": sys.version.split()[0], "spark": spark.version,
                            "platform": platform.platform(), "master": spark.sparkContext.master},
            "configuration": {"rows": ROWS, "batches": BATCHES, "target_file_bytes": TARGET,
                              "repetitions": REPETITIONS, "partitioning": "none"},
            "original": original, "binpack_layout": baseline, "sort_layout": sorted_layout,
            "binpack_rewrite": binpack, "sort_rewrite": sort,
            "validation": {"original_to_binpack": checks1, "binpack_to_sort": checks2},
            "candidate_comparison": effects, "timings": timings, "checks": checks,
            "passed": all(checks.values()),
            "limitations": [
                "Candidate full-file bytes are metadata-derived, not physical or billed scan bytes.",
                "Sort follows binpack on the same table; this is not a comparison of independent rewrite costs.",
                "Timings use local warm/mixed caches and are exploratory.",
            ],
        }
        RESULT.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
        print("\nEXPERIMENT SUMMARY")
        print(f"Files: original={original['files']}, binpack={baseline['files']}, sort={sorted_layout['files']}")
        print(json.dumps(effects, indent=2))
        for name, val in timings.items():
            print(f"{name}: {val['binpack_median_ms']:.2f} -> {val['sort_median_ms']:.2f} ms")
        for name, passed in checks.items():
            print(f"[{'PASS' if passed else 'FAIL'}] {name}")
        print(f"Results saved to: {RESULT}")
        if not all(checks.values()):
            raise RuntimeError("EXP-002 setup or integrity checks failed")
        print("EXP-002 PASSED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
