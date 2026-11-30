import copy
import unittest
from lakedoctor.benchmarking.robustness import (SCENARIOS, histories, profile_history, load_layout, verify_evidence, stress)
from lakedoctor.benchmarking.fixture import specification, workload, digest
from lakedoctor.benchmarking.baselines import build
from lakedoctor.benchmarking.comparison import DAYS, counts, candidates, choose, evaluate, oracle, predict
from lakedoctor.prediction.layout import FileRange, candidate_bytes


def toy_evidence():
    spec=specification(); schema,queries,training,held=workload(spec)
    target=spec['target_file_bytes']; budget=3*target
    orig={d:[FileRange(600000,1,10000),FileRange(600000,1,10000)] for d in DAYS}
    pred=predict(orig,target); meas=copy.deepcopy(pred)
    def summary(d,fs):
        return dict(files=len(fs),bytes=sum(x.size_bytes for x in fs),records=next(s['rows'] for s in spec['scopes'] if s['event_date']==d),small_files=sum(x.size_bytes<target for x in fs),candidate_bytes_100_200=candidate_bytes(fs,100,200))
    f=dict(schema_version=1,kind='benchmark_fixture',run_id='fixture',table=spec['table'],snapshot_id='100',passed=True,
        checks={k:True for k in ('scope_coverage','exact_logical_fixture','metadata_records_match','complete_file_metrics','key_distribution','snapshot_unchanged')},
        physical={d:summary(d,orig[d]) for d in DAYS},logical={s['event_date']:dict(rows=s['rows'],unique_ids=s['rows'],invalid_rows=0,min_id=s['start_id'],max_id=s['end_id']-1) for s in spec['scopes']},
        total_rows=spec['total_rows'],total_files=16,total_bytes=9600000)
    for k,v in [('specification',spec),('schema',schema),('queries',queries),('training',training),('heldout',held)]: f[k+'_sha256']=digest(v)
    b=build(f,spec,schema,queries,training,budget); c=counts(training['scenarios']['training']['events'])
    policies={p['policy']:[x['partition'] for x in p['selected']] for p in b['plans']}; policies['lakedoctor_uniform']=choose(orig,pred,c,budget)
    frozen=dict(schema_version=1,kind='benchmark_frozen_plan',fixture_sha256=digest(f),baseline_sha256=digest(b),training_sha256=digest(training),snapshot_id='100',budget_input_bytes=budget,training_counts=c,policies=policies,predicted_candidates=[vars(x) for x in candidates(orig,pred,c)],predicted_training={k:evaluate(orig,pred,v,c,budget) for k,v in policies.items()},execution_authorized=False)
    lv=dict(schema_equal=True,before_count=f['total_rows'],after_count=f['total_rows'],removed_rows=0,added_rows=0)
    actions={d:dict(before_snapshot=str(100+i),after_snapshot=str(101+i),rewrite_seconds=1.,checks={k:True for k in ('outside_scope_unchanged','target_files_replaced','records_preserved','rewrite_metrics','new_snapshot','exact_equivalence','main_unchanged')},logical=lv.copy(),before=summary(d,orig[d]),after=summary(d,meas[d]),metrics=[dict(rewritten_data_files_count=2,added_data_files_count=2,rewritten_bytes_count=1200000,failed_data_files_count=0,removed_delete_files_count=0)]) for i,d in enumerate(DAYS)}
    h=counts(held['scenarios']['stable']['events']); stable={k:evaluate(orig,meas,v,h,budget) for k,v in policies.items()}; stable['hindsight_oracle']=oracle(orig,meas,h,budget)
    comparison=dict(schema_version=1,kind='benchmark_comparison',passed=True,fixture_run_id=f['run_id'],fixture_sha256=digest(f),baseline_sha256=digest(b),frozen_plan_sha256=digest(frozen),table=f['table'],initial_snapshot='100',final_snapshot='108',budget_input_bytes=budget,target_file_bytes=target,actions=actions,final_logical=lv,measurement_input_bytes=f['total_bytes'],heldout_sha256=digest(held),heldout_counts=h,stable_results=stable)
    for k,layout in [('original_layout',orig),('predicted_layout',pred),('measured_layout',meas)]: comparison[k]={d:[vars(x) for x in fs] for d,fs in layout.items()}
    return f,b,frozen,comparison,spec,schema,queries,training,held


class RobustnessTests(unittest.TestCase):
    def setUp(self): self.training=workload(specification())[2]
    def test_unchanged_history_cannot_predict_abrupt_drift(self):
        a=profile_history(self.training,histories(self.training,'stable')); b=profile_history(self.training,histories(self.training,'abrupt_drift'))
        self.assertEqual(a[1:],b[1:]); self.assertEqual(a[0]['profile_gate'],b[0]['profile_gate']); self.assertEqual(a[0]['js_divergence_bits'],0)
    def test_observed_shift_detected(self):
        p,b,r,w=profile_history(self.training,histories(self.training,'observed_shift'))
        self.assertEqual((b['q01'],r['q08']),(80,80)); self.assertEqual(p['gate_reasons'],['distribution_shift']); self.assertAlmostEqual(p['js_divergence_bits'],.5733292599075533)
    def test_settled_shift_reopens_gate(self):
        p,b,r,w=profile_history(self.training,histories(self.training,'settled_shift'))
        self.assertEqual(b,r); self.assertEqual(r['q08'],80); self.assertEqual(p['profile_gate'],'eligible_for_review')
    def test_no_heldout_event_ids(self):
        held=workload(specification())[3]; ids={e['event_id'] for s in held['scenarios'].values() for e in s['events']}
        for s in SCENARIOS:
            es=histories(self.training,s); self.assertEqual(len(es),240); self.assertFalse(ids & {e['event_id'] for e in es})
    def test_weights_are_nonnegative_integers(self):
        _,_,_,w=profile_history(self.training,histories(self.training,'observed_shift')); self.assertTrue(all(type(v) is int and v>=0 for v in w.values())); self.assertGreater(w['q08'],w['q01'])
    def test_invalid_layout(self):
        with self.assertRaises(ValueError): load_layout({})
        with self.assertRaises(ValueError): load_layout({d:[dict(size_bytes=1,lo=2,hi=1)] for d in DAYS})
    def test_frozen_digest_mismatch(self):
        a=toy_evidence(); a[2]['policies']['no_maintenance']=[DAYS[0]]
        with self.assertRaisesRegex(ValueError,'frozen digest'): verify_evidence(*a)
    def test_failed_rewrite_rejected(self):
        a=toy_evidence(); a[3]['actions'][DAYS[0]]['checks']['exact_equivalence']=False
        with self.assertRaisesRegex(ValueError,'rewrite checks'): verify_evidence(*a)
    def test_tampered_layout_rejected(self):
        a=toy_evidence(); a[3]['measured_layout'][DAYS[0]][0]['size_bytes']+=1
        with self.assertRaisesRegex(ValueError,'file summary'): verify_evidence(*a)
    def test_snapshot_chain_rejected(self):
        a=toy_evidence(); a[3]['actions'][DAYS[1]]['before_snapshot']='999'
        with self.assertRaisesRegex(ValueError,'snapshot chain'): verify_evidence(*a)
    def test_stable_result_tamper(self):
        a=toy_evidence(); a[3]['stable_results']['no_maintenance']['avoided_candidate_bytes']=1
        with self.assertRaisesRegex(ValueError,'stable replay'): verify_evidence(*a)
    def test_full_stress_and_budget(self):
        a=toy_evidence(); r=stress(*a); self.assertFalse(r['execution_authorized']); self.assertEqual(r,stress(*a))
        s=r['scenarios']; self.assertEqual(s['stable']['policies'],s['abrupt_drift']['policies']); self.assertEqual(s['observed_shift']['outcomes']['lakedoctor_gated']['decision'],'abstain'); self.assertEqual(s['observed_shift']['outcomes']['lakedoctor_gated']['input_bytes'],0)
        for scenario in s.values():
            for v in scenario['outcomes'].values(): self.assertLessEqual(v['input_bytes'],r['budget_input_bytes']); self.assertGreaterEqual(v['regret_candidate_bytes'],0)
