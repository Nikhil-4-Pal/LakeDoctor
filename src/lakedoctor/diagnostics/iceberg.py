"""Spark adapter: read metadata only, never modify an Iceberg table."""
import re
from .health import summarize


def validate_table(table):
    if not re.fullmatch(r'local\.[A-Za-z_][A-Za-z_0-9]*(?:\.[A-Za-z_][A-Za-z_0-9]*)+', table):
        raise ValueError('Expected local.namespace.table using simple identifiers')
    return table


def inspect_table(spark, table, *, snapshot_id=None, target_bytes, small_bytes, max_groups=10000):
    from pyspark.sql import functions as F
    table = validate_table(table)
    if not 0 < small_bytes <= target_bytes or max_groups < 1:
        raise ValueError('Invalid thresholds or max_groups')
    if snapshot_id is None:
        row = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()
        if row is None or row[0] is None:
            raise ValueError('Table has no committed main snapshot')
        snapshot_id = int(row[0])
    # Iceberg metadata-table time travel binds the scan to the chosen snapshot.
    files = spark.sql(
    f"SELECT * FROM {table}.files "
    f"VERSION AS OF {int(snapshot_id)}"
)
    part = F.to_json(F.col('partition'), {'ignoreNullFields':'false'}) if 'partition' in files.columns else F.lit(None).cast('string')
    size = F.col('file_size_in_bytes')
    is_small = size < small_bytes
    groups = (files.withColumn('partition_json',part)
        .groupBy('spec_id','partition_json','content')
        .agg(F.count('*').alias('files'), F.sum(size).alias('bytes'),
             F.sum('record_count').alias('records'), F.min(size).alias('min_bytes'),
             F.max(size).alias('max_bytes'),
             F.sum(F.when(is_small,1).otherwise(0)).alias('small_files'),
             F.sum(F.when(is_small,size).otherwise(0)).alias('small_bytes'))
        .limit(max_groups+1).collect())
    if len(groups)>max_groups:
        raise ValueError('Metadata group limit exceeded; refusing partial report')
    report = summarize([r.asDict() for r in groups],target_bytes=target_bytes,small_bytes=small_bytes)
    return {'schema_version':1,'table':table,'snapshot_id':str(snapshot_id),'mode':'read_only_metadata',**report,
            'limitations':['Physical file record counts are not logical row counts when deletes apply.',
                           'Partition fields and spec IDs are metadata representations; evolved specs are not merged.',
                           'Fragmentation is a diagnostic signal, not a rewrite or savings recommendation.',
                           'Only committed snapshots and local Hadoop catalog supported. Partition values may be sensitive.']}
