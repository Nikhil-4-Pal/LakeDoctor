"""EXP-006: Freeze counterfactual estimates before native Iceberg sort rewrites."""
import hashlib
import json
import platform
import sys
import uuid
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean
from time import perf_counter

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
from lakedoctor.prediction.layout import FileRange, candidate_bytes, predict_sorted

RUN = uuid.uuid4().hex[:12]
WAREHOUSE = ROOT / "warehouse" / "exp006" / RUN
RESULTS = ROOT / "benchmarks" / "results"
RESULT = RESULTS / f"exp006-{RUN}.json"
FROZEN = RESULTS / "predictions" / f"exp006-{RUN}-pre.json"
ROWS = 320_000
BATCHES = 4
TARGET = 1024 * 1024
SAMPLE_FRACTION = 0.03
SAMPLE_CAP = 50_000
SEED = 20261130
PREDICATES = {"hot_point": (100, 100), "narrow": (100, 200),
              "middle": (5000, 6000), "upper": (9200, 9500),
              "broad": (1, 8000), "full_domain": (1, 10000),
              "outside_domain": (10001, 11000)}
DISTRIBUTIONS = {
    "uniform": "pmod(xxhash64(id, 11), 10000) + 1",
    "skewed": "CASE WHEN pmod(xxhash64(id, 19), 10) < 9 THEN pmod(xxhash64(id, 11), 1000) + 1 ELSE pmod(xxhash64(id, 23), 10000) + 1 END",
    "bimodal": "CASE WHEN pmod(xxhash64(id, 19), 2) = 0 THEN pmod(xxhash64(id, 11), 1000) + 1 ELSE pmod(xxhash64(id, 23), 1000) + 9001 END",
}


def now():
    return datetime.now(timezone.utc).isoformat()


def make_spark():
    return (SparkSession.builder.appName("LakeDoctor-EXP-006").master("local[4]")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.local.type", "hadoop")
            .config("spark.sql.catalog.local.warehouse", str(WAREHOUSE))
            .getOrCreate())


def table(name):
    return f"local.lakedoctor.exp006_{name}"


def snapshot(spark, name):
    return int(spark.sql(f"SELECT snapshot_id FROM {table(name)}.refs WHERE name = 'main'").first()[0])


def create_data(spark, name, expression):
    t = table(name)
    spark.sql(f"""CREATE TABLE {t} (
        transaction_id BIGINT, customer_id BIGINT, amount_cents BIGINT, payload STRING
    ) USING iceberg TBLPROPERTIES (
        'format-version' = '2', 'write.format.default' = 'parquet',
        'write.target-file-size-bytes' = '{TARGET}',
        'write.metadata.metrics.column.customer_id' = 'full')""")
    for batch in range(BATCHES):
        size = ROWS // BATCHES
        (spark.range(batch * size, (batch + 1) * size)
         .selectExpr("id AS transaction_id", f"CAST(({expression}) AS BIGINT) AS customer_id",
                     "pmod(xxhash64(id, 7), 100000) + 1 AS amount_cents",
                     "sha2(CAST(id AS STRING), 256) AS payload")
         .writeTo(t).append())
    assert spark.table(t).count() == ROWS


def observe(spark, name):
    rows = spark.sql(f"""SELECT file_size_in_bytes AS size_bytes,
        record_count AS records,
        readable_metrics.customer_id.lower_bound AS lo,
        readable_metrics.customer_id.upper_bound AS hi
        FROM {table(name)}.files WHERE content = 0""").collect()
    files = [FileRange(int(r.size_bytes), r.lo, r.hi) for r in rows]
    if not files:
        raise RuntimeError("No data files")
    return {"snapshot_id": snapshot(spark, name), "file_count": len(files),
            "bytes": sum(f.size_bytes for f in files),
            "records": sum(r.records for r in rows),
            "missing_bounds": sum(f.lo is None or f.hi is None for f in files),
            "file_metadata": [asdict(f) for f in files]}


def ranges(observation):
    return [FileRange(**r) for r in observation["file_metadata"]]


def estimates(files):
    return {key: candidate_bytes(files, *bounds) for key, bounds in PREDICATES.items()}


def forecast(spark, name):
    start = perf_counter()
    base = observe(spark, name)
    files = ranges(base)
    baseline = estimates(files)
    uniform = predict_sorted(files, TARGET)
    metadata_seconds = perf_counter() - start
    start = perf_counter()
    # This may scan the key column across the snapshot. No claim of free sampling.
    values = (spark.sql(f"SELECT customer_id FROM {table(name)} VERSION AS OF {base['snapshot_id']}")
              .sample(False, SAMPLE_FRACTION, SEED).limit(SAMPLE_CAP + 1).collect())
    if len(values) > SAMPLE_CAP:
        raise RuntimeError("Sample cap exceeded; lower sample fraction")
    if any(r.customer_id is None for r in values):
        raise RuntimeError("Null sort keys unsupported in EXP-006")
    sampled = predict_sorted(files, TARGET, [int(r.customer_id) for r in values])
    sample_seconds = perf_counter() - start
    return {"before": base, "metadata_model_seconds": metadata_seconds,
            "sample_and_model_seconds": sample_seconds, "sample_count": len(values),
            "predicted_file_count": len(uniform),
            "predicted_layouts": {"uniform": [asdict(f) for f in uniform],
                                  "sample_quantile": [asdict(f) for f in sampled]},
            "predicted_candidate_bytes": {"no_change": baseline,
                                          "uniform": estimates(uniform),
                                          "sample_quantile": estimates(sampled)}}


def rewrite(spark, name):
    start = perf_counter()
    rows = spark.sql(f"""CALL local.system.rewrite_data_files(
        table => 'lakedoctor.exp006_{name}', strategy => 'sort',
        sort_order => 'customer_id ASC NULLS FIRST',
        options => map('rewrite-all', 'true', 'target-file-size-bytes', '{TARGET}'))""").collect()
    spark.catalog.refreshTable(table(name))
    return {"seconds": perf_counter() - start, "procedure_metrics": [r.asDict(recursive=True) for r in rows]}


def equivalence(spark, name, before, after):
    a = spark.sql(f"SELECT * FROM {table(name)} VERSION AS OF {before}")
    b = spark.sql(f"SELECT * FROM {table(name)} VERSION AS OF {after}")
    return {"schema_equal": a.schema == b.schema, "before_count": a.count(),
            "after_count": b.count(), "removed_rows": a.exceptAll(b).count(),
            "added_rows": b.exceptAll(a).count()}


def score(predicted, actual, baseline, total):
    rows = {}
    for key in PREDICATES:
        p, a, b = predicted[key], actual[key], baseline[key]
        rows[key] = {"predicted_after_bytes": p, "observed_after_bytes": a,
                     "predicted_signed_savings_bytes": b-p, "observed_signed_savings_bytes": b-a,
                     "signed_after_error_bytes": p-a, "absolute_error_bytes": abs(p-a),
                     "absolute_error_percent_of_base_layout": 100*abs(p-a)/total}
    return {"predicates": rows, "mae_bytes": mean(r["absolute_error_bytes"] for r in rows.values()),
            "mean_signed_after_error_bytes": mean(r["signed_after_error_bytes"] for r in rows.values()),
            "mae_percent_of_base_layout": mean(r["absolute_error_percent_of_base_layout"] for r in rows.values())}


def main():
    FROZEN.parent.mkdir(parents=True, exist_ok=True)
    spark = make_spark()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS local.lakedoctor")
        forecasts = {}
        for name, expr in DISTRIBUTIONS.items():
            print(f"[DATA] {name}", flush=True)
            create_data(spark, name, expr)
            forecasts[name] = forecast(spark, name)
        # Commit all predictions to disk before any rewrite; do not retune on outputs.
        payload = {"experiment_id": "EXP-006", "run_id": RUN, "frozen_at_utc": now(),
                   "predicates": PREDICATES, "forecasts": forecasts}
        encoded = json.dumps(payload, indent=2, sort_keys=True).encode()
        FROZEN.write_bytes(encoded)
        digest = hashlib.sha256(encoded).hexdigest()
        print(f"[FROZEN] {FROZEN} sha256={digest}", flush=True)
        outcomes = {}
        for name in DISTRIBUTIONS:
            pred = forecasts[name]
            assert snapshot(spark, name) == pred["before"]["snapshot_id"]
            print(f"[REWRITE] {name}", flush=True)
            metrics = rewrite(spark, name)
            after = observe(spark, name)
            observed = estimates(ranges(after))
            validation = equivalence(spark, name, pred["before"]["snapshot_id"], after["snapshot_id"])
            scores = {model: score(estimate, observed, pred["predicted_candidate_bytes"]["no_change"], pred["before"]["bytes"])
                      for model, estimate in pred["predicted_candidate_bytes"].items()}
            outcomes[name] = {"after": after, "rewrite": metrics, "observed_candidate_bytes": observed,
                              "validation": validation, "scores": scores}
            for model, result in scores.items():
                print(f"[MAE] {name} {model}: {result['mae_percent_of_base_layout']:.3f}% of base bytes")
        aggregate = {m: {"mean_mae_percent_of_base_layout": mean(o["scores"][m]["mae_percent_of_base_layout"] for o in outcomes.values()),
                         "mean_mae_bytes": mean(o["scores"][m]["mae_bytes"] for o in outcomes.values())}
                     for m in ("no_change", "uniform", "sample_quantile")}
        checks = {
            "all_datasets_evaluated": set(outcomes) == set(DISTRIBUTIONS),
            "frozen_predictions_unchanged": hashlib.sha256(FROZEN.read_bytes()).hexdigest() == digest,
            "complete_bounds": all(forecasts[n]["before"]["missing_bounds"] == outcomes[n]["after"]["missing_bounds"] == 0 for n in outcomes),
            "multiple_files_per_layout": all(min(forecasts[n]["before"]["file_count"], outcomes[n]["after"]["file_count"]) > 1 for n in outcomes),
            "new_snapshots": all(forecasts[n]["before"]["snapshot_id"] != outcomes[n]["after"]["snapshot_id"] for n in outcomes),
            "rewrite_success": all(o["rewrite"]["procedure_metrics"] and all(r["failed_data_files_count"] == 0 and r["rewritten_data_files_count"] > 0 for r in o["rewrite"]["procedure_metrics"]) for o in outcomes.values()),
            "exact_equivalence": all(v["schema_equal"] and v["before_count"] == v["after_count"] == ROWS and v["removed_rows"] == v["added_rows"] == 0 for v in (o["validation"] for o in outcomes.values())),
            "all_predicates_scored": all(set(s["predicates"]) == set(PREDICATES) for o in outcomes.values() for s in o["scores"].values()),
        }
        report = {"experiment_id": "EXP-006", "run_id": RUN, "timestamp_utc": now(),
                  "environment": {"python": sys.version.split()[0], "spark": spark.version, "platform": platform.platform()},
                  "configuration": {"rows_per_dataset": ROWS, "batches": BATCHES, "target_file_bytes": TARGET, "sample_fraction": SAMPLE_FRACTION, "seed": SEED, "predicates": PREDICATES},
                  "frozen_prediction_sha256": digest, "frozen_predictions": payload,
                  "outcomes": outcomes, "aggregate_scores": aggregate, "checks": checks,
                  "passed": all(checks.values()), "limitations": [
                      "Observed candidate full-file bytes derive from post-rewrite metadata, not measured physical or billed I/O.",
                      "Virtual files assume equal sizes, unchanged total compressed bytes and one global sort group; real Iceberg output can differ.",
                      "Sample reads may scan the key column; sample overhead is reported as local wall time, not billed cost.",
                      "Three synthetic distributions and fixed predicates; no confidence intervals or production generalization.",
                      "Missing bounds, null sort keys and insufficient samples are unsupported for prediction; no automated rewrite decisions."]}
        RESULT.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print("\nEXPERIMENT SUMMARY")
        print(json.dumps(aggregate, indent=2))
        for name, passed in checks.items():
            print(f"[{'PASS' if passed else 'FAIL'}] {name}")
        print(f"Results saved to: {RESULT}")
        assert report["passed"], "EXP-006 acceptance failed"
        print("EXP-006 PASSED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
