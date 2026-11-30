"""Sort-only byte-budget comparison. No SQL execution or monetary forecast."""
from collections import Counter
from dataclasses import dataclass
from itertools import combinations
from .fixture import specification
from lakedoctor.prediction.layout import FileRange, candidate_bytes, predict_sorted
from lakedoctor.planner.budget import Candidate, exact

DAYS=tuple(s['event_date'] for s in specification()['scopes'])
IDS=tuple(f'q{i:02}' for i in range(1,11))

@dataclass(frozen=True)
class File:
    path: str
    day: str
    size: int
    records: int
    lo: int
    hi: int
    def __post_init__(self):
        if not self.path or self.day not in DAYS or any(type(v) is not int for v in (self.size,self.records,self.lo,self.hi)) or self.size<=0 or self.records<=0 or not 1<=self.lo<=self.hi<=10000:
            raise ValueError('invalid file metadata')

def counts(events):
    if len({e['event_id'] for e in events})!=len(events): raise ValueError('duplicate events')
    c=Counter(e['query_id'] for e in events)
    if not set(c)<=set(IDS): raise ValueError('unknown query ID')
    return {i:c[i] for i in IDS}

def group(files):
    if len({f.path for f in files})!=len(files) or {f.day for f in files}!=set(DAYS): raise ValueError('invalid file set')
    return {d:tuple(f for f in files if f.day==d) for d in DAYS}

def ranges(files):
    return [FileRange(f.size,f.lo,f.hi) for f in files]

def vector(layout):
    return tuple(candidate_bytes(layout[d],100,200) for d in DAYS)+(sum(candidate_bytes(layout[d],100,100) for d in DAYS),sum(f.size_bytes for d in DAYS for f in layout[d]))

def workload_bytes(v,c):
    return sum(x*c[q] for q,x in zip(IDS,v,strict=True))

def chosen_layout(original, alternatives, selected):
    if len(set(selected))!=len(selected) or not set(selected)<=set(alternatives): raise ValueError('invalid selection')
    return {d:alternatives[d] if d in selected else original[d] for d in DAYS}

def candidates(original, alternatives, c):
    before=workload_bytes(vector(original),c)
    return [Candidate(d,'sort',sum(f.size_bytes for f in original[d]),before-workload_bytes(vector(chosen_layout(original,alternatives,[d])),c)) for d in DAYS if d in alternatives]

def choose(original, alternatives, c, budget):
    return [a.scope for a in exact(candidates(original,alternatives,c),budget).selected]

def evaluate(original, alternatives, selected, c, budget):
    used=sum(f.size_bytes for d in selected for f in original[d]);
    if used>budget: raise ValueError('budget exceeded')
    before=vector(original); after=vector(chosen_layout(original,alternatives,selected))
    b=workload_bytes(before,c); a=workload_bytes(after,c)
    return dict(selected=list(selected),input_bytes=used,before_query_bytes=dict(zip(IDS,before)),after_query_bytes=dict(zip(IDS,after)),before_workload_bytes=b,after_workload_bytes=a,avoided_candidate_bytes=b-a,reduction_fraction=(b-a)/b if b else None)

def oracle(original, alternatives,c,budget):
    # Independent exhaustive reference, including skip and negative-gain actions.
    feasible=[]
    for n in range(len(alternatives)+1):
        for s in combinations(sorted(alternatives),n):
            if sum(f.size_bytes for d in s for f in original[d])<=budget:
                feasible.append(evaluate(original,alternatives,s,c,budget))
    return min(feasible,key=lambda x:(-x['avoided_candidate_bytes'],x['input_bytes'],x['selected']))

def predict(original,target):
    return {d:predict_sorted(fs,target) for d,fs in original.items() if len(fs)>1}

def summarize(files,target):
    return {d:dict(files=len(fs),bytes=sum(f.size for f in fs),records=sum(f.records for f in fs),small_files=sum(f.size<target for f in fs),candidate_bytes_100_200=candidate_bytes(ranges(fs),100,200)) for d,fs in group(files).items()}

def transition(before,after,day,metrics):
    b=group(before); a=group(after)
    return {'outside_scope_unchanged':all(set(b[d])==set(a[d]) for d in DAYS if d!=day), 'target_files_replaced':not ({f.path for f in b[day]}&{f.path for f in a[day]}), 'records_preserved':all(sum(f.records for f in b[d])==sum(f.records for f in a[d]) for d in DAYS), 'rewrite_metrics':bool(metrics) and all(m['failed_data_files_count']==0 and m.get('removed_delete_files_count',0)==0 for m in metrics) and sum(m['rewritten_data_files_count'] for m in metrics)==len(b[day]) and sum(m['rewritten_bytes_count'] for m in metrics)==sum(f.size for f in b[day]) and sum(m['added_data_files_count'] for m in metrics)==len(a[day])}
