import copy
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

EXPERIMENTS=Path(__file__).resolve().parents[2]/'benchmarks'/'experiments'
sys.path.insert(0,str(EXPERIMENTS))
import c03_athena_telemetry as c

class TestCloudAthenaTelemetry(unittest.TestCase):
    def test_hash_vectors(self):
        for i,h in [(0,-5252525462095825812),(1,-7001672635703045582),(42,-6876166290308861218),(-1,3858142552250413010),(239999,-6321738091306410036)]:
            self.assertEqual(c.spark_long_hash(i),h)

    def test_expected_aggregates(self):
        self.assertEqual(c.expected(),{'full':[240000,28799880000,1199899893,15360000],'partition':[120000,14399880000,598372037,7680000],'narrow_p1':[1222,148583576,183486,78208],'narrow_p2':[1211,143590385,180909,77504],'global_point':[15,1910515,1500,960]})

    def test_query_binding(self):
        q=c.queries('123')
        self.assertEqual(len(q),5)
        self.assertTrue(all('FOR VERSION AS OF 123' in x for x in q.values()))
        self.assertNotIn(' WHERE ',q['full'])
        self.assertIn("event_date = DATE '2026-01-02' AND customer_id BETWEEN 100 AND 200",q['narrow_p2'])
        with self.assertRaises(RuntimeError): c.queries('1; DROP TABLE x')
        with self.assertRaises(RuntimeError): c.queries(str(2**63))

    def test_billing_proxy(self):
        for n,want in [(0,10*c.MIB),(1,10*c.MIB),(10*c.MIB,10*c.MIB),(10*c.MIB+1,11*c.MIB)]:
            self.assertEqual(c.billing_proxy(n),want)
        with self.assertRaises(RuntimeError): c.billing_proxy(-1)

    def test_source_validation(self):
        p={'schema_version':1,'kind':'cloud_iceberg_smoke','region':c.REGION,'database':c.DATABASE,'table':c.TABLE,'rows':c.ROWS,'format_version':2,'append_batches':4,'missing_rows':0,'extra_rows':0,'passed':True,'glue_metadata_pointer_verified':True,'s3_active_objects_verified':True,'snapshot_id':'123','partitions':{f'2026-01-0{i}':{'records':120000,'files':12,'bytes':100} for i in (1,2)},'files':24,'active_data_bytes':200}
        c.validate_source(p)
        p['files']=23
        with self.assertRaises(RuntimeError): c.validate_source(p)

    def execution(self):
        return {'QueryExecutionId':'qid','Query':'select','WorkGroup':c.WORKGROUP,'Status':{'State':'SUCCEEDED'},'EngineVersion':{'EffectiveEngineVersion':'Athena engine version 3'},'ResultConfiguration':{'OutputLocation':'s3://bucket/athena-results/qid.csv'},'Statistics':{'ResultReuseInformation':{'ReusedPreviousResult':False},'DataScannedInBytes':100,'EngineExecutionTimeInMillis':1,'TotalExecutionTimeInMillis':2}}

    def results(self):
        return {'ResultSet':{'Rows':[{'Data':[{'VarCharValue':x} for x in ['n','id_sum','key_sum','payload_len']]},{'Data':[{'VarCharValue':str(x)} for x in [1,2,3,64]]}]}}

    def test_telemetry_guards(self):
        ex=self.execution(); self.assertEqual(c.telemetry(ex,'qid','select','bucket')['scan_bytes'],100)
        ex['Statistics']['ResultReuseInformation']['ReusedPreviousResult']=True
        with self.assertRaises(RuntimeError): c.telemetry(ex,'qid','select','bucket')
        ex=self.execution(); ex['Statistics']['DataScannedInBytes']=c.CUTOFF+1
        with self.assertRaises(RuntimeError): c.telemetry(ex,'qid','select','bucket')

    def test_result_parse(self):
        self.assertEqual(c.result_values(self.results()),[1,2,3,64])
        p=self.results();p['ResultSet']['Rows'].append(p['ResultSet']['Rows'][1])
        with self.assertRaises(RuntimeError): c.result_values(p)

    def test_mock_query_success(self):
        with tempfile.TemporaryDirectory() as t, patch.object(c,'aws',side_effect=[{'QueryExecutionId':'qid'},{'QueryExecution':self.execution()},self.results()]) as api:
            out=Path(t); r=c.run_query('select','a'*64,'bucket',out)
            self.assertEqual(r['result'],[1,2,3,64]); self.assertEqual(api.call_count,3)
            self.assertIn('ResultReuseByAgeConfiguration={Enabled=false}',api.call_args_list[0].args)
            self.assertTrue((out/'execution-id.json').exists());self.assertTrue((out/'execution.json').exists())

    def test_mock_failure_cancels(self):
        ex=self.execution();ex['Status']['State']='FAILED'
        with tempfile.TemporaryDirectory() as t, patch.object(c,'aws',side_effect=[{'QueryExecutionId':'qid'},{'QueryExecution':ex},{}]) as api:
            with self.assertRaises(RuntimeError): c.run_query('select','a'*64,'bucket',Path(t))
            self.assertEqual(api.call_args.args,('athena','stop-query-execution','--query-execution-id','qid'))

    def test_summary(self):
        rs=[{'query':'full','scan_bytes':n,'engine_ms':n,'total_ms':n+1,'modeled_billable_bytes':10*c.MIB} for n in (1,3,2)]
        self.assertEqual(c.summarize(rs)['full'],{'runs':3,'median_scan_bytes':2,'median_engine_ms':2,'median_total_ms':3,'total_modeled_billable_bytes':30*c.MIB})

if __name__=='__main__': unittest.main()
