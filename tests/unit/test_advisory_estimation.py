import copy, unittest
from decimal import Decimal
from lakedoctor.advisor.estimation import estimate, layout_groups, candidate, profile_queries
from lakedoctor.diagnostics.health import summarize
from lakedoctor.persistence.metadata_store import digest, validate_report
from lakedoctor.prediction.layout import FileRange
from lakedoctor.workload.profiling import profile

TABLE='local.demo.transactions'

def fixture():
    groups=[]; files=[]
    for d in ('2026-01-01','2026-01-02'):
        groups.append(dict(spec_id=0,partition_json='{"event_date":"'+d+'"}',content=0,files=2,bytes=200,records=20,min_bytes=100,max_bytes=100,small_files=2,small_bytes=200))
        for i in range(2): files.append(dict(file_id=d+str(i),spec_id=0,content=0,partition={'event_date':d},size_bytes=100,records=10,lo=1,hi=100,null_count=0))
    r=dict(schema_version=1,mode='read_only_metadata',table=TABLE,snapshot_id='1',**summarize(groups,target_bytes=200,small_bytes=150))
    l=dict(schema_version=1,kind='file_layout',evidence_kind='synthetic_fixture',table=TABLE,snapshot_id='1',inspection_sha256=digest(validate_report(r)),partition_model='declared_identity_event_date_spec0',sort_key='customer_id',files=files)
    obs={'query_id':'q','table':TABLE,'status':'supported','reason':None,'constraints':{'customer_id':{'type':'integer','lower':1,'upper':1}}}
    report={'schema_version':1,'dialect':'spark','observations':[obs],'status_counts':{'supported':1}}
    schedule=[{'event_id':str(i),'query_id':'q','observed_at':t} for i,t in enumerate(['2026-11-20T00:00:00Z','2026-11-27T00:00:00Z'])]
    p=profile(report,schedule,table=TABLE,as_of='2026-12-01T00:00:00Z',min_usable=1,evidence_kind='synthetic')
    cfg={'status':'illustrative_not_region_verified','currency':'USD','tariff':{'scan_usd_per_unit':'1','scan_unit_bytes':100,'rounding_bytes':100,'minimum_bytes':100,'compute_usd_per_dpu_hour':'1','compute_minimum_seconds':60,'get_usd_per_1000':'0','put_usd_per_1000':'0','storage_usd_per_unit_month':'0','storage_unit_bytes':100},'assumptions':{'horizon_days':7,'retention_days':7,'cloud_seconds':3600,'cloud_dpus':1,'validation_usd':'0','other_usd':'0','query_gets_before':0,'query_gets_after':0,'maintenance_gets':0,'maintenance_puts':0}}
    return r,l,p,cfg

class AdvisoryTests(unittest.TestCase):
    def test_binpack_no_savings(self):
        x=estimate(*fixture()); self.assertEqual(len(x['candidates']),2); self.assertTrue(all(c['decision']=='skip' and Decimal(c['gross_savings_usd'])==0 for c in x['candidates']))
    def test_sort_break_even(self):
        x=estimate(*fixture(),target_bytes=100); self.assertEqual(len(x['candidates']),2); self.assertTrue(all(Decimal(c['net_benefit_usd'])==0 for c in x['candidates']))
    def test_whole_query_rounding(self):
        r,l,p,c=fixture(); c['tariff']['rounding_bytes']=400; c['tariff']['minimum_bytes']=400
        x=estimate(r,l,p,c,target_bytes=100); self.assertTrue(all(Decimal(z['gross_savings_usd'])==0 for z in x['candidates']))
    def test_date_pruning(self):
        sig={'constraints':{'event_date':{'lower':'2026-01-01','upper':'2026-01-01'}}}
        self.assertEqual(candidate({'2026-01-01':[FileRange(10,1,10)],'2026-01-02':[FileRange(20,1,10)]},sig),10)
    def test_missing_bounds_retained(self):
        self.assertEqual(candidate({'2026-01-01':[FileRange(100,None,None)]},{'constraints':{'customer_id':{'lower':999,'upper':999}}}),100)
    def test_null_sort_abstention(self):
        r,l,p,c=fixture(); l['files'][0]['null_count']=None
        x=estimate(r,l,p,c,target_bytes=100); self.assertEqual([z['partition'] for z in x['candidates']],['2026-01-02'])
    def test_layout_totals(self):
        r,l,p,c=fixture(); l['files'][0]['size_bytes']+=1
        with self.assertRaises(ValueError): estimate(r,l,p,c)
    def test_snapshot_mismatch(self):
        r,l,p,c=fixture(); l['snapshot_id']='2'
        with self.assertRaises(ValueError): estimate(r,l,p,c)
    def test_duplicate_file(self):
        r,l,p,c=fixture(); l['files'][1]['file_id']=l['files'][0]['file_id']
        with self.assertRaises(ValueError): estimate(r,l,p,c)
    def test_profile_gate(self):
        r,l,p,c=fixture(); p['config']['min_usable']=2; p['gate_reasons']=['baseline_insufficient_usable_events','recent_insufficient_usable_events']; p['profile_gate']='abstain'
        x=estimate(r,l,p,c); self.assertEqual(x['status'],'abstain'); self.assertEqual(x['candidates'],[])
    def test_tampered_gate(self):
        r,l,p,c=fixture(); p['profile_gate']='abstain'
        with self.assertRaises(ValueError): estimate(r,l,p,c)
    def test_volume(self):
        r,l,p,c=fixture(); q,_=profile_queries(p,TABLE,30); self.assertEqual(sum(z['projected_queries'] for z in q),4)
    def test_signed_regression(self):
        r,l,p,c=fixture(); l['files'][1]['lo']=50; l['files'][1]['hi']=100
        x=estimate(r,l,p,c); self.assertLess(Decimal(x['candidates'][0]['gross_savings_usd']),0)

if __name__=='__main__': unittest.main()
