"""Collect bounded file-level metadata for an explicitly declared identity-date fixture."""
import argparse, hashlib, json, sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from lakedoctor.diagnostics.iceberg import validate_table
from lakedoctor.persistence.metadata_store import validate_report,digest
from lakedoctor.advisor.estimation import layout_groups


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--warehouse',type=Path,required=True); p.add_argument('--inspection',type=Path,required=True)
    p.add_argument('--output',type=Path,required=True); p.add_argument('--max-files',type=int,default=10000)
    p.add_argument('--declare-identity-event-date',action='store_true',required=True)
    a=p.parse_args(); r=validate_report(json.loads(a.inspection.read_text())); table=validate_table(r['table']); sid=int(r['snapshot_id'])
    if a.output.exists() or a.max_files<1: p.error('Output exists or invalid file limit')
    from pyspark.sql import SparkSession, functions as F
    spark=(SparkSession.builder.appName('LakeDoctor-layout').master('local[4]').config('spark.ui.enabled','false').config('spark.sql.session.timeZone','UTC').config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions').config('spark.sql.catalog.local','org.apache.iceberg.spark.SparkCatalog').config('spark.sql.catalog.local.type','hadoop').config('spark.sql.catalog.local.warehouse',str(a.warehouse.resolve(strict=True))).getOrCreate())
    try:
        spark.sparkContext.setLogLevel('ERROR')
        df=spark.sql(f'SELECT * FROM {table}.files VERSION AS OF {sid}')
        # Missing metrics remain unknown, not zero. Nested field detection avoids analysis errors.
        def metric(name):
            try:
                df.schema['readable_metrics'].dataType['customer_id'].dataType[name]
            except (KeyError,TypeError,AttributeError,IndexError): return F.lit(None)
            return F.col('readable_metrics.customer_id.'+name)
        rows=df.select('spec_id','content','file_path','file_size_in_bytes','record_count',F.to_json('partition',{'ignoreNullFields':'false'}).alias('partition_json'),metric('lower_bound').alias('lo'),metric('upper_bound').alias('hi'),metric('null_value_count').alias('null_count')).limit(a.max_files+1).collect()
        if len(rows)>a.max_files: raise ValueError('File limit exceeded; no partial layout')
        files=[{'file_id':hashlib.sha256(x.file_path.encode()).hexdigest(),'spec_id':x.spec_id,'content':x.content,'partition':json.loads(x.partition_json),'size_bytes':x.file_size_in_bytes,'records':x.record_count,'lo':x.lo,'hi':x.hi,'null_count':x.null_count} for x in rows]
        layout={'schema_version':1,'kind':'file_layout','evidence_kind':'snapshot_metadata','table':table,'snapshot_id':str(sid),'inspection_sha256':digest(r),'partition_model':'declared_identity_event_date_spec0','sort_key':'customer_id','files':sorted(files,key=lambda f:f['file_id'])}
        layout_groups(r,layout)
        a.output.parent.mkdir(parents=True,exist_ok=True)
        with a.output.open('x') as f: json.dump(layout,f,indent=2,allow_nan=False); f.write('\n')
        print(f'Collected {len(files)} files | Snapshot {sid} | {a.output}')
    finally: spark.stop()

if __name__=='__main__': main()
