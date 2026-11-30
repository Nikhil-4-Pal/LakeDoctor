"""Independent, whole-query marginal economics for one scope/action at a time."""
from collections import defaultdict
from datetime import date
from decimal import Decimal as D, ROUND_CEILING, ROUND_FLOOR
import math
from lakedoctor.persistence.metadata_store import validate_report, digest, canonical
from lakedoctor.workload.profiling import validate_observation, js_divergence
from lakedoctor.prediction.layout import FileRange, predict_sorted
from lakedoctor.economics.cost_model import Tariff, query_cost, maintenance_cost, storage_delta, billed_bytes


def integer(x, minimum=0):
    if type(x) is not int or x < minimum: raise ValueError('Invalid integer')
    return x


def day(x):
    if not isinstance(x,str) or date.fromisoformat(x).isoformat()!=x: raise ValueError('Expected ISO date')
    return x


def layout_groups(inspection, layout):
    r=validate_report(inspection)
    if layout.get('schema_version')!=1 or layout.get('kind')!='file_layout': raise ValueError('Unsupported layout')
    if (layout['table'],layout['snapshot_id'],layout['inspection_sha256']) != (r['table'],r['snapshot_id'],digest(r)):
        raise ValueError('Layout does not match inspection identity/digest')
    if layout.get('evidence_kind') not in {'snapshot_metadata','synthetic_fixture'}: raise ValueError('Unknown layout evidence')
    if layout.get('partition_model')!='declared_identity_event_date_spec0' or layout.get('sort_key')!='customer_id': raise ValueError('Unsupported layout model')
    if r['totals']['delete_files'] or r['totals']['unknown_content_files']: raise ValueError('Delete/unknown content unsupported')
    expected={}
    for s in r['scopes']:
        if s['spec_id']!=0 or set(s['partition'])!={'event_date'} or s['unsupported_content']: raise ValueError('Unsupported partition spec/content')
        expected[day(s['partition']['event_date'])]=s
    groups=defaultdict(list); paths=set()
    for f in layout['files']:
        if f['spec_id']!=0 or set(f['partition'])!={'event_date'} or f['content']!=0: raise ValueError('Unsupported file content/spec')
        key=day(f['partition']['event_date']); p=f['file_id']
        if not isinstance(p,str) or not p or p in paths: raise ValueError('Invalid/duplicate file ID')
        paths.add(p)
        n=integer(f['records'],1); size=integer(f['size_bytes'],1)
        lo,hi=f['lo'],f['hi']; nulls=f['null_count']
        if any(v is not None and type(v) is not int for v in (lo,hi)): raise ValueError('Noninteger bound')
        if nulls is not None and integer(nulls)>n: raise ValueError('Invalid null count')
        FileRange(size,lo,hi)
        groups[key].append(f)
    if set(groups)!=set(expected): raise ValueError('Layout scope mismatch')
    for k,files in groups.items():
        s=expected[k]
        if (len(files),sum(f['size_bytes'] for f in files),sum(f['records'] for f in files)) != (s['data_files'],s['data_bytes'],s['physical_data_records']):
            raise ValueError('Layout totals mismatch')
    return dict(sorted(groups.items()))


def profile_queries(profile, table, horizon):
    if profile.get('schema_version')!=1 or profile.get('kind')!='workload_profile' or profile.get('table')!=table: raise ValueError('Profile table/schema mismatch')
    if profile.get('evidence_kind')!='synthetic' or profile.get('execution_evidence') is not False: raise ValueError('M05 supports explicit synthetic scenarios only')
    cfg=profile['config']; windows=[]; reasons=[]
    if not math.isfinite(cfg['window_days']) or cfg['window_days']<=0 or integer(cfg['min_usable'],1)<1 or not 0<=cfg['min_coverage']<=1 or not 0<=cfg['drift_threshold']<=1: raise ValueError('Invalid profile config')
    for label in ('baseline','recent'):
        w=profile[label]; sc=w['status_counts']; allowed={'supported','unfiltered','empty','unsupported_unattributed','other_table'}
        if set(sc)-allowed or sum(integer(v) for v in sc.values())!=integer(w['event_count']): raise ValueError('Invalid status counts')
        usable=sc.get('supported',0)+sc.get('unfiltered',0); known=usable+sc.get('empty',0); relevant=known+sc.get('unsupported_unattributed',0)
        cov=known/relevant if relevant else None
        if w['usable_count']!=usable or w['coverage']!=cov: raise ValueError('Invalid profile coverage')
        freq={}; weight=[]
        for item in w['signatures']:
            s=item['signature']; validate_observation(s)
            if s['table']!=table or s['status'] not in {'supported','unfiltered'}: raise ValueError('Invalid usable signature')
            k=canonical(s); n=integer(item['count'],1); v=item['decayed_count']
            if k in freq or not math.isfinite(v) or not 0<v<=n: raise ValueError('Invalid signature count/weight')
            freq[k]=n; weight.append((s,D(str(v))))
        if sum(freq.values())!=usable: raise ValueError('Usable count mismatch')
        if usable<cfg['min_usable']: reasons.append(label+'_insufficient_usable_events')
        if cov is None or cov<cfg['min_coverage']: reasons.append(label+'_low_coverage')
        windows.append((freq,weight,usable))
    drift=js_divergence(windows[0][0],windows[1][0]); recorded=profile['js_divergence_bits']
    if (drift is None)!=(recorded is None) or (drift is not None and not math.isclose(drift,recorded,abs_tol=1e-12)): raise ValueError('Invalid recorded divergence')
    if drift is None: reasons.append('drift_unavailable')
    elif drift>=cfg['drift_threshold']: reasons.append('distribution_shift')
    if reasons!=profile['gate_reasons'] or profile['profile_gate']!=('abstain' if reasons else 'eligible_for_review'): raise ValueError('Invalid evidence gate')
    if reasons: return [],reasons
    # Reallocate projected volume by normalized recency weights; largest remainder rounding.
    _,weights,n=windows[1]; days=D(str(cfg['window_days']))
    if days<=0: raise ValueError('Invalid window')
    total=int((D(n)*horizon/days).to_integral_value(rounding=ROUND_FLOOR)); denom=sum(v for _,v in weights)
    quotas=[D(total)*v/denom for _,v in weights]; counts=[int(q) for q in quotas]
    order=sorted(range(len(weights)),key=lambda i:(-(quotas[i]-counts[i]),canonical(weights[i][0])))
    for i in order[:total-sum(counts)]: counts[i]+=1
    for s,_ in weights:
        for c,r in s['constraints'].items():
            if (c,r['type']) not in {('event_date','date'),('customer_id','integer')}: raise ValueError('Unsupported advisory constraint')
    return [{'signature':s,'projected_queries':n} for (s,_),n in zip(weights,counts)],[]


def candidate(layout, signature):
    c=signature['constraints']; d=c.get('event_date'); k=c.get('customer_id'); total=0
    for part,files in layout.items():
        if d and ((d['lower'] is not None and part<d['lower']) or (d['upper'] is not None and part>d['upper'])): continue
        for f in files:
            if k and f.lo is not None and f.hi is not None and ((k['lower'] is not None and f.hi<k['lower']) or (k['upper'] is not None and f.lo>k['upper'])): continue
            total+=f.size_bytes
    return total


def estimate(inspection, layout, profile, config, *, target_bytes=None):
    r=validate_report(inspection); groups=layout_groups(r,layout)
    a=config['assumptions']; tariff=Tariff(**config['tariff']); horizon=integer(a['horizon_days'],1)
    if config.get('status')!='illustrative_not_region_verified' or config.get('currency')!='USD': raise ValueError('Only illustrative USD tariffs supported')
    target=integer(target_bytes if target_bytes is not None else r['thresholds']['target_file_bytes'],1)
    queries,reasons=profile_queries(profile,r['table'],horizon)
    report={'schema_version':1,'kind':'advisory_estimate','table':r['table'],'snapshot_id':r['snapshot_id'],'inspection_sha256':digest(r),'layout_sha256':digest(layout),'profile_sha256':digest(profile),'tariff_sha256':digest(config),'evidence_kind':'synthetic','layout_evidence_kind':layout['evidence_kind'],'execution_authorized':False,'target_file_bytes':target,'horizon_days':horizon,'scale':1,'scan_proxy_fraction':'1','profile_gate':profile['profile_gate'],'gate_reasons':reasons,'queries':queries,'candidates':[],'scope_notes':[], 'limitations':['Synthetic projected successful-query scenario; no production forecast. Candidate bytes are not physical or billed I/O.','Assumes declared identity event_date spec 0; no spec evolution, deletes or null sort keys for sort.','One action at a time; marginal savings are not additive across scopes. Recompute whole-query billing for any combined plan.','Uniform sort and single-output binpack preserve total compressed bytes. No latency monetization or sampling.','Illustrative tariffs, assumed maintenance runtime and requests; no real cloud spend.']}
    if reasons: report['status']='abstain'; return report
    before={k:[FileRange(f['size_bytes'],f['lo'],f['hi']) for f in fs] for k,fs in groups.items()}
    before_bytes=[candidate(before,q['signature']) for q in queries]
    maint=maintenance_cost(seconds=a['cloud_seconds'],dpus=a['cloud_dpus'],get_requests=a['maintenance_gets'],put_requests=a['maintenance_puts'],validation_usd=a['validation_usd'],other_usd=a['other_usd'],tariff=tariff)['total_usd']
    for part,files in before.items():
        total=sum(f.size_bytes for f in files); actions={}; notes=[]
        if len(files)>1 and total<=target:
            complete=all(f.lo is not None and f.hi is not None for f in files)
            actions['binpack']=[FileRange(total,min(f.lo for f in files) if complete else None,max(f.hi for f in files) if complete else None)]
        else: notes.append('single_output_binpack_not_applicable')
        if total>target and all(f['null_count']==0 and f['lo'] is not None and f['hi'] is not None for f in groups[part]):
            actions['sort_uniform']=predict_sorted(files,target)
        else: notes.append('sort_requires_multiple_virtual_files_and_complete_nonnull_bounds')
        report['scope_notes'].append({'partition':part,'notes':notes})
        for name,virtual in actions.items():
            new=dict(before,**{part:virtual}); after_bytes=[candidate(new,q['signature']) for q in queries]
            detail=[]; gross=D(0)
            for q,b,c in zip(queries,before_bytes,after_bytes):
                # Round once per whole query, never per scope.
                delta=(query_cost(b,a['query_gets_before'],tariff)-query_cost(c,a['query_gets_after'],tariff))*q['projected_queries']; gross+=delta
                detail.append({'signature':q['signature'],'projected_queries':q['projected_queries'],'before_candidate_bytes':b,'after_candidate_bytes':c,'before_billed_proxy_bytes':billed_bytes(b,tariff),'after_billed_proxy_bytes':billed_bytes(c,tariff),'signed_savings_usd':str(delta)})
            storage=storage_delta(old_bytes=total,new_bytes=sum(f.size_bytes for f in virtual),horizon_days=horizon,retention_days=a['retention_days'],tariff=tariff)
            fixed=maint+storage; net=gross-fixed
            report['candidates'].append({'partition':part,'action':name,'before_files':len(files),'predicted_after_files':len(virtual),'virtual_layout':[{'size_bytes':f.size_bytes,'lo':f.lo,'hi':f.hi} for f in virtual],'maintenance_usd':str(maint),'storage_delta_usd':str(storage),'fixed_horizon_cost_usd':str(fixed),'gross_savings_usd':str(gross),'net_benefit_usd':str(net),'decision':'positive_scenario' if net>0 else 'skip','query_details':detail})
    report['status']='evaluated'; return report
