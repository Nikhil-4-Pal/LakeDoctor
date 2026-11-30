"""Local Spark entry point for LakeDoctor read-only diagnostics."""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from lakedoctor.diagnostics.iceberg import inspect_table, validate_table


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command',required=True)
    inspect = commands.add_parser('inspect',help='Inspect a committed Iceberg snapshot')
    inspect.add_argument('--warehouse',type=Path,required=True)
    inspect.add_argument('--table',required=True)
    inspect.add_argument('--snapshot-id',type=int)
    inspect.add_argument('--target-file-bytes',type=int,default=128*1024**2)
    inspect.add_argument('--small-file-bytes',type=int,default=32*1024**2)
    inspect.add_argument('--max-groups',type=int,default=10000)
    inspect.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    validate_table(args.table)
    warehouse=args.warehouse.resolve(strict=True)
    if not warehouse.is_dir(): parser.error('warehouse must be an existing directory')
    if not 0 < args.small_file_bytes <= args.target_file_bytes or args.max_groups < 1:
        parser.error('Invalid thresholds or group limit')
    if args.output.exists(): parser.error('Output already exists; select a new path')
    from pyspark.sql import SparkSession
    spark=(SparkSession.builder.appName('LakeDoctor-inspect').master('local[4]')
        .config('spark.ui.enabled','false').config('spark.sql.shuffle.partitions','8')
        .config('spark.sql.session.timeZone','UTC')
        .config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
        .config('spark.sql.catalog.local','org.apache.iceberg.spark.SparkCatalog')
        .config('spark.sql.catalog.local.type','hadoop')
        .config('spark.sql.catalog.local.warehouse',str(warehouse)).getOrCreate())
    try:
        spark.sparkContext.setLogLevel('ERROR')
        report=inspect_table(spark,args.table,snapshot_id=args.snapshot_id,target_bytes=args.target_file_bytes,
                             small_bytes=args.small_file_bytes,max_groups=args.max_groups)
        args.output.parent.mkdir(parents=True,exist_ok=True)
        with args.output.open('x',encoding='utf-8') as stream:
            json.dump(report,stream,indent=2,allow_nan=False)
            stream.write('\n')
        print(json.dumps(report['totals'],indent=2))
        print(f"Snapshot {report['snapshot_id']} | Report saved: {args.output}")
    finally:
        spark.stop()


if __name__=='__main__': main()
