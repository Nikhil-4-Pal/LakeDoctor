"""Windowed profiles of submitted statements; not a successful-execution ledger."""
import math
import json
import hashlib
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone, date


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def utc(value):
    if not isinstance(value, str):
        raise ValueError('Timestamp must be an ISO-8601 string')
    t = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if t.tzinfo is None:
        raise ValueError('Timezone-aware timestamp required')
    return t.astimezone(timezone.utc)


def signature(observation):
    return canonical({'table': observation['table'], 'status': observation['status'],
                      'constraints': observation['constraints']})


def js_divergence(a, b):
    """Base-2 Jensen-Shannon divergence, not its square-root distance."""
    if any(not math.isfinite(v) or v < 0 for v in [*a.values(), *b.values()]):
        raise ValueError('Distribution weights must be finite and nonnegative')
    sa, sb = sum(a.values()), sum(b.values())
    if not sa or not sb:
        return None
    result = 0.0
    for k in sorted(a.keys() | b.keys()):
        p, q = a.get(k, 0)/sa, b.get(k, 0)/sb
        m = (p+q)/2
        if p: result += .5*p*math.log2(p/m)
        if q: result += .5*q*math.log2(q/m)
    return max(0., min(1., result))


def validate_observation(o):
    status = o.get('status')
    if status not in {'supported', 'unfiltered', 'empty', 'unsupported'}:
        raise ValueError('Unknown observation status')
    c = o.get('constraints')
    if not isinstance(c, dict): raise ValueError('Invalid constraints')
    if status == 'unsupported':
        if c or o.get('table') is not None: raise ValueError('Unsupported observation must not have attribution')
        return
    if not isinstance(o.get('table'), str) or not o['table'].strip(): raise ValueError('Missing table')
    if status == 'unfiltered':
        if c: raise ValueError('Unfiltered observation has constraints')
        return
    if not c: raise ValueError('Missing constraints')
    empty = False
    for col, interval in c.items():
        if not isinstance(col, str) or not col or not isinstance(interval, dict): raise ValueError('Invalid constraint')
        kind = interval.get('type')
        if kind not in {'date','integer'}: raise ValueError('Unsupported constraint type')
        if interval.get('empty') is True:
            if set(interval) != {'type','empty'}: raise ValueError('Invalid empty constraint')
            empty = True
            continue
        if set(interval) != {'type','lower','upper'}: raise ValueError('Invalid range fields')
        lo, hi = interval['lower'], interval['upper']
        for v in (lo, hi):
            if v is None: continue
            if kind == 'integer' and type(v) is not int: raise ValueError('Invalid integer bound')
            if kind == 'date' and (not isinstance(v,str) or date.fromisoformat(v).isoformat()!=v): raise ValueError('Invalid date bound')
        if lo is not None and hi is not None and lo > hi: raise ValueError('Reversed range')
    if empty != (status == 'empty'): raise ValueError('Empty constraint/status mismatch')


def profile(report, schedule, *, table, as_of, window_days=7, half_life_days=3,
            min_usable=10, min_coverage=.8, drift_threshold=.2, evidence_kind='submitted'):
    if report.get('schema_version') != 1 or report.get('dialect') != 'spark': raise ValueError('Unsupported M03 report')
    if evidence_kind not in {'submitted','synthetic'}: raise ValueError('Unsupported evidence kind')
    if not isinstance(table,str) or not table.strip(): raise ValueError('table required')
    if any(not math.isfinite(x) or x <= 0 for x in (window_days,half_life_days)) or type(min_usable) is not int or min_usable < 1:
        raise ValueError('Invalid window, half-life or minimum evidence')
    if not 0 <= min_coverage <= 1 or not 0 <= drift_threshold <= 1: raise ValueError('Invalid thresholds')
    end = utc(as_of); split = end-timedelta(days=window_days); start = split-timedelta(days=window_days)
    observations = {}
    for o in report['observations']:
        q = o['query_id']
        if not isinstance(q,str) or not q or q in observations: raise ValueError('Invalid/duplicate query_id')
        validate_observation(o); observations[q] = o
    if dict(Counter(o['status'] for o in observations.values())) != report['status_counts']:
        raise ValueError('M03 status count mismatch')
    windows = {'baseline': [], 'recent': []}; seen = set(); outside = 0
    for e in schedule:
        eid = e['event_id']
        if not isinstance(eid,str) or not eid or eid in seen: raise ValueError('Invalid/duplicate event_id')
        seen.add(eid)
        if e['query_id'] not in observations: raise ValueError('Unknown query_id in schedule')
        t = utc(e['observed_at']); o = observations[e['query_id']]
        if t >= end: raise ValueError('Event at/after exclusive as_of boundary')
        if t < start: outside += 1; continue
        windows['baseline' if t < split else 'recent'].append((t,eid,o))
    def summarize(events, left, right):
        counts = Counter(); freq = Counter(); weights = defaultdict(list)
        for t,eid,o in sorted(events,key=lambda x:(x[0],x[1])):
            if o['status']=='unsupported': counts['unsupported_unattributed'] += 1; continue
            if o['table'] != table: counts['other_table'] += 1; continue
            counts[o['status']] += 1
            if o['status']=='empty': continue
            k = signature(o); freq[k] += 1
            weights[k].append(2**(-((right-t).total_seconds()/86400)/half_life_days))
        usable = counts['supported']+counts['unfiltered']; known = usable+counts['empty']
        relevant = known+counts['unsupported_unattributed']
        return {'start_inclusive':left.isoformat(),'end_exclusive':right.isoformat(),
                'event_count':len(events),'status_counts':dict(counts), 'usable_count':usable,
                'coverage':known/relevant if relevant else None,
                'signatures':[{'signature':json.loads(k),'count':freq[k],'decayed_count':math.fsum(weights[k])} for k in sorted(freq)]}
    baseline=summarize(windows['baseline'],start,split); recent=summarize(windows['recent'],split,end)
    def counts(w): return {canonical(r['signature']):r['count'] for r in w['signatures']}
    drift=js_divergence(counts(baseline),counts(recent)); reasons=[]
    for label,w in [('baseline',baseline),('recent',recent)]:
        if w['usable_count'] < min_usable: reasons.append(label+'_insufficient_usable_events')
        if w['coverage'] is None or w['coverage'] < min_coverage: reasons.append(label+'_low_coverage')
    if drift is None: reasons.append('drift_unavailable')
    elif drift >= drift_threshold: reasons.append('distribution_shift')
    quality='abstain' if reasons else 'eligible_for_review'
    return {'schema_version':1,'kind':'workload_profile','table':table,'evidence_kind':evidence_kind,
            'as_of':end.isoformat(),'config':{'window_days':window_days,'half_life_days':half_life_days,'min_usable':min_usable,'min_coverage':min_coverage,'drift_threshold':drift_threshold},
            'input_report_sha256':digest(report),'schedule_sha256':digest(sorted(schedule,key=lambda e:e['event_id'])),
            'events_before_windows':outside,'baseline':baseline,'recent':recent,'js_divergence_bits':drift,
            'profile_gate':quality,'gate_reasons':reasons,'execution_evidence':False,
            'limitations':['Exact literal constraint signatures; not normalized query templates or partition attribution.',
                           'Coverage conservatively counts all unattributed unsupported statements against target-table evidence.',
                           'Empty predicates count toward coverage but not usable scan-demand signatures.',
                           'Drift uses raw counts; decayed counts are relative to each window end. No production forecast or execution authorization.',
                           'Thresholds are illustrative, not calibrated statistical tests; submitted/synthetic events are not verified executions.']}
