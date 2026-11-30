"""EXP-003: Partition-scoped sort rewrites and workload-aware allocation.

Run with spark-submit + Iceberg 1.12.0. All tables are disposable local fixtures.
The policy comparison uses measured per-partition candidate bytes, not actual I/O or bills.
"""
import json
import platform
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
RUN_ID = uuid.uuid4().hex[:12]
WAREHOUSE = ROOT / 'warehouse' / 'exp003' / RUN_ID
RESULT = ROOT / 'benchmarks' / 'results' / f'exp003-{RUN_ID}.json'
TABLE = 'local.lakedoctor.transactions'
DAYS = (1, 2, 3, 4)
ROWS, BATCHES, TARGET = 800_000, 8, 1024 * 1024
LOW, HIGH = 100, 200
# Explicit synthetic query counts for a common single-partition predicate.
# The planner sees TRAIN only; held-out scenarios are used for evaluation.
TRAIN = {1: 2, 2: 10, 3: 50, 4: 500}
HOLDOUT = {
    'stable': {1: 3, 2: 12, 3: 60, 4: 450},
    'drift': {1: 500, 2: 10, 3: 50, 4: 2},
}


def make_spark():
    return (SparkSession.builder.appName('LakeDoctor-EXP-003')
            .master('local[4]')
            .config('spark.sql.shuffle.partitions', '8')
            .config('spark.ui.enabled', 'false')
            .config('spark.sql.session.timeZone', 'UTC')
            .config('spark.sql.extensions', 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
            .config('spark.sql.catalog.local', 'org.apache.iceberg.spark.SparkCatalog')
            .config('spark.sql.catalog.local.type', 'hadoop')
            .config('spark.sql.catalog.local.warehouse', str(WAREHOUSE))
            .getOrCreate())


def snapshot(spark):
    return int(spark.sql(f"SELECT snapshot_id FROM {TABLE}.refs WHERE name='main'").first()[0])


def create_data(spark):
    spark.sql('CREATE NAMESPACE IF NOT EXISTS local.lakedoctor')
    spark.sql(f"""CREATE TABLE {TABLE} (
        transaction_id BIGINT, event_day INT, customer_id BIGINT,
        amount_cents BIGINT, payload STRING
    ) USING iceberg PARTITIONED BY (event_day)
    TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet',
      'write.target-file-size-bytes'='{TARGET}',
      'write.metadata.metrics.column.customer_id'='full')""")
    for batch in range(BATCHES):
        size = ROWS // BATCHES
        (spark.range(batch * size, (batch + 1) * size)
         .selectExpr('id AS transaction_id',
                     'CAST(pmod(id, 4) + 1 AS INT) AS event_day',
                     'pmod(xxhash64(id), 10000) + 1 AS customer_id',
                     'pmod(xxhash64(id, 7), 100000) + 1 AS amount_cents',
                     'sha2(CAST(id AS STRING), 256) AS payload')
         .writeTo(TABLE).append())
        print(f'[INGEST] {batch + 1}/{BATCHES}')
    assert spark.table(TABLE).count() == ROWS


def observe(spark):
    groups = {day: [] for day in DAYS}
    for row in spark.sql(f"""SELECT partition.event_day AS day, file_path AS path,
        file_size_in_bytes AS bytes, record_count AS records,
        readable_metrics.customer_id.lower_bound AS lo,
        readable_metrics.customer_id.upper_bound AS hi
        FROM {TABLE}.files WHERE content=0""").collect():
        f = row.asDict()
        groups[f.pop('day')].append(f)
    assert all(groups.values()), 'Missing partition files'
    return groups


def summarize(files):
    touched = [f for f in files if f['lo'] is None or f['hi'] is None
               or (f['lo'] <= HIGH and f['hi'] >= LOW)]
    return {'files': len(files), 'bytes': sum(f['bytes'] for f in files),
            'records': sum(f['records'] for f in files),
            'missing_bounds': sum(f['lo'] is None or f['hi'] is None for f in files),
            'candidate_files': len(touched),
            'candidate_full_file_bytes': sum(f['bytes'] for f in touched)}


def rewrite(spark, day):
    start = perf_counter()
    metrics = [r.asDict(recursive=True) for r in spark.sql(f"""
      CALL local.system.rewrite_data_files(
        table => 'lakedoctor.transactions', strategy => 'sort',
        sort_order => 'customer_id ASC NULLS FIRST',
        where => 'event_day = {day}',
        options => map('rewrite-all', 'true', 'target-file-size-bytes', '{TARGET}',
                       'partial-progress.enabled', 'false'))
    """).collect()]
    seconds = perf_counter() - start
    spark.catalog.refreshTable(TABLE)
    assert metrics and all(m['failed_data_files_count'] == 0 for m in metrics)
    return {'seconds': seconds, 'procedure_metrics': metrics,
            'rewritten_bytes': sum(m['rewritten_bytes_count'] for m in metrics)}
def plan(before):
    # Input-byte budget allows any one partition but not two for the balanced fixture.
    budget = max(x['bytes'] for x in before.values())
    assert min(x['bytes'] for x in before.values()) * 2 > budget
    # Decisions use ONLY pre-rewrite metadata + training counts; no oracle leakage.
    # Proxy assumes comparable sort opportunity per candidate byte across partitions.
    static = max(DAYS, key=lambda p: (before[p]['files'], -p))
    aware = max(DAYS, key=lambda p: (
        TRAIN[p] * before[p]['candidate_full_file_bytes'] / before[p]['bytes'], -p))
    return budget, {'skip': [], 'file_count': [static], 'workload_aware': [aware]}


def evaluate(before, after, rewrites, policies, budget, counts):
    baseline = sum(counts[p] * before[p]['candidate_full_file_bytes'] for p in DAYS)
    outcomes = {}
    for name, selected in policies.items():
        spent = sum(rewrites[p]['rewritten_bytes'] for p in selected)
        weighted = sum(counts[p] * (after if p in selected else before)[p]['candidate_full_file_bytes'] for p in DAYS)
        outcomes[name] = {'selected_partitions': selected, 'rewrite_input_bytes': spent,
                          'within_budget': spent <= budget, 'weighted_candidate_bytes': weighted,
                          'candidate_bytes_avoided': baseline - weighted,
                          'candidate_reduction_percent': 100 * (baseline-weighted)/baseline if baseline else None}
    return outcomes


def main():
    RESULT.parent.mkdir(parents=True, exist_ok=True)
    spark = make_spark()
    spark.sparkContext.setLogLevel('ERROR')
    try:
        print(f'EXP-003 | {RUN_ID}')
        create_data(spark)
        initial = observe(spark)
        before = {p: summarize(initial[p]) for p in DAYS}
        base_snapshot = snapshot(spark)
        budget, policies = plan(before)
        print(f'[PLAN] input-byte budget={budget:,}; policies={policies}')
        after, rewrites = {}, {}
        scope_checks, snapshot_checks, untouched_inputs = [], [], []
        previous = initial
        previous_snapshot = base_snapshot
        for day in DAYS:
            # Execute each disjoint candidate for evaluation; do not run one policy after another.
            rewrites[day] = rewrite(spark, day)
            current = observe(spark)
            new_snapshot = snapshot(spark)
            scope_checks.append(all({f['path'] for f in current[p]} ==
                                    {f['path'] for f in previous[p]} for p in DAYS if p != day))
            untouched_inputs.append({f['path'] for f in previous[day]} ==
                                    {f['path'] for f in initial[day]})
            snapshot_checks.append(new_snapshot != previous_snapshot)
            after[day] = summarize(current[day])
            rewrites[day]['snapshot_id'] = new_snapshot
            print(f'[SORT] day={day}: {before[day]["candidate_files"]} -> {after[day]["candidate_files"]} candidate files; {rewrites[day]["rewritten_bytes"]:,} input bytes')
            previous, previous_snapshot = current, new_snapshot
        left = spark.sql(f'SELECT * FROM {TABLE} VERSION AS OF {base_snapshot}')
        right = spark.sql(f'SELECT * FROM {TABLE} VERSION AS OF {previous_snapshot}')
        validation = {'schema_equal': left.schema == right.schema, 'before_count': left.count(),
                      'after_count': right.count(), 'removed_rows': left.exceptAll(right).count(),
                      'added_rows': right.exceptAll(left).count()}
        # Offline hindsight oracle includes skipping; it is NOT the planner.
        all_choices = {'oracle_skip': [], **{f'oracle_day_{p}': [p] for p in DAYS}}
        evaluations = {}
        for name, counts in HOLDOUT.items():
            outcomes = evaluate(before, after, rewrites, policies, budget, counts)
            options = evaluate(before, after, rewrites, all_choices, budget, counts)
            best = max((v for v in options.values() if v['within_budget']),
                       key=lambda v: v['candidate_bytes_avoided'])
            evaluations[name] = {'query_counts': counts, 'policies': outcomes, 'hindsight_oracle': best}
            print(f'\n[HOLDOUT] {name}')
            for policy, row in outcomes.items():
                print(f'{policy}: partitions={row["selected_partitions"]}, candidate bytes avoided={row["candidate_bytes_avoided"]:,}')
        checks = {
            'balanced_rows': all(before[p]['records'] == after[p]['records'] == ROWS//4 for p in DAYS),
            'multiple_files_per_partition_before': all(before[p]['files'] > 1 for p in DAYS),
            'complete_bounds': all(before[p]['missing_bounds'] == after[p]['missing_bounds'] == 0 for p in DAYS),
            'partition_scoped_rewrites': all(scope_checks) and all(untouched_inputs),
            'new_snapshots': all(snapshot_checks),
            'rewrite_bytes_match_input': all(rewrites[p]['rewritten_bytes'] == before[p]['bytes'] for p in DAYS),
            'budget_compliance': all(v['within_budget'] for e in evaluations.values() for v in e['policies'].values()),
            'exact_logical_equivalence': (validation['schema_equal'] and validation['before_count'] == validation['after_count'] == ROWS and validation['removed_rows'] == validation['added_rows'] == 0),
        }
        # Do not require policy superiority: negative findings are valid research outcomes.
        report = {'experiment_id': 'EXP-003', 'run_id': RUN_ID,
                  'timestamp_utc': datetime.now(timezone.utc).isoformat(),
                  'environment': {'python': sys.version.split()[0], 'spark': spark.version, 'platform': platform.platform()},
                  'configuration': {'rows': ROWS, 'batches': BATCHES, 'target_file_bytes': TARGET,
                                    'predicate': [LOW, HIGH], 'partition_column': 'event_day'},
                  'base_snapshot': base_snapshot, 'final_snapshot': previous_snapshot,
                  'before': before, 'after': after, 'rewrites': rewrites,
                  'training_query_counts': TRAIN, 'input_byte_budget': budget, 'plans': policies,
                  'evaluations': evaluations, 'validation': validation, 'checks': checks, 'passed': all(checks.values()),
                  'limitations': ['Synthetic workload counts; no actual production trace.',
                                  'Offline additive policy replay from disjoint partition rewrites, not separate policy executions.',
                                  'Candidate full-file bytes are not actual scan bytes or dollar savings.',
                                  'Budget caps input bytes only, not compute, storage or total I/O.',
                                  'Frequency-weighted proxy is not a calibrated counterfactual estimator.']}
        RESULT.write_text(json.dumps(report, indent=2, default=str), encoding='utf-8')
        for name, passed in checks.items():
            print(f'[{"PASS" if passed else "FAIL"}] {name}')
        print(f'Results saved to: {RESULT}')
        assert report['passed'], 'EXP-003 acceptance checks failed'
        print('EXP-003 PASSED')
    finally:
        spark.stop()


if __name__ == '__main__':
    main()