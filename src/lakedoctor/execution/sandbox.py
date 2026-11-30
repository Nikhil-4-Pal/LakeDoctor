"""Snapshot-bound single-action sandbox protocol. Not a production executor."""
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
import re

TABLE = 'local.lakedoctor.sandbox_transactions'
TARGET = 1048576


def digest(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()


class Rejected(ValueError):
    pass


@dataclass(frozen=True)
class File:
    path: str
    day: int
    size: int
    records: int
    lo: int
    hi: int

    def __post_init__(self):
        if not isinstance(self.path, str) or not self.path or type(self.day) is not int or self.day not in (1, 2):
            raise Rejected('invalid file identity or partition')
        if any(type(x) is not int for x in (self.size,self.records,self.lo,self.hi)) or self.size <= 0 or self.records <= 0 or self.lo > self.hi:
            raise Rejected('invalid file metrics')


@dataclass(frozen=True)
class State:
    snapshot: str
    files: tuple[File, ...]

    def __post_init__(self):
        if not isinstance(self.snapshot,str) or not re.fullmatch(r'[1-9][0-9]*',self.snapshot) or int(self.snapshot)>2**63-1:
            raise Rejected('invalid snapshot')
        if len({f.path for f in self.files}) != len(self.files) or {f.day for f in self.files} != {1,2}:
            raise Rejected('invalid file set')

    def fingerprint(self):
        return digest([vars(f) for f in sorted(self.files,key=lambda f:f.path)])

    def scope(self,day):
        return tuple(f for f in self.files if f.day==day)

    def summary(self):
        return {str(d): {'files':len(self.scope(d)), 'bytes':sum(f.size for f in self.scope(d)), 'records':sum(f.records for f in self.scope(d)), 'candidate_bytes_100_200':sum(f.size for f in self.scope(d) if f.lo<=200 and f.hi>=100)} for d in (1,2)}


def make_plan(state, run_id, day, action):
    if not isinstance(run_id,str) or not re.fullmatch(r'[0-9a-f]{12}',run_id): raise Rejected('invalid run id')
    if type(day) is not int or day not in (1,2) or action not in ('binpack','sort'): raise Rejected('invalid action or scope')
    files=state.scope(day)
    if len(files)<2: raise Rejected('scope not fragmented')
    return {'schema_version':1,'kind':'sandbox_validation_plan','run_id':run_id,'table':TABLE,'snapshot_id':state.snapshot,'layout_sha256':state.fingerprint(),'day':day,'action':action,'target_file_bytes':TARGET,'input_files':len(files),'input_bytes':sum(f.size for f in files),'economic_authorization':False}


def authorize(plan, state, run_id, expected_digest, *, sandbox_opt_in=False):
    if not sandbox_opt_in: raise Rejected('explicit sandbox opt-in required')
    if not isinstance(plan,dict) or plan.get('kind')!='sandbox_validation_plan': raise Rejected('advisory plans cannot execute')
    if digest(plan)!=expected_digest: raise Rejected('plan digest mismatch')
    if plan.get('snapshot_id')!=state.snapshot: raise Rejected('stale snapshot')
    if plan.get('layout_sha256')!=state.fingerprint(): raise Rejected('layout changed')
    if plan!=make_plan(state,run_id,plan.get('day'),plan.get('action')): raise Rejected('plan does not match sandbox contract')


def rewrite_sql(plan):
    # Only fixed table, enumerated strategy and integer partition are accepted.
    day=plan['day']; action=plan['action']
    if type(day) is not int or day not in (1,2) or action not in ('binpack','sort') or plan['target_file_bytes']!=TARGET or plan['table']!=TABLE:
        raise Rejected('unsupported native rewrite')
    sort="sort_order => 'customer_id ASC NULLS FIRST'," if action=='sort' else ''
    return f"""CALL local.system.rewrite_data_files(
      table => 'lakedoctor.sandbox_transactions', strategy => '{action}', {sort}
      where => 'event_day = {day}',
      options => map('rewrite-all','true','target-file-size-bytes','{TARGET}', 'partial-progress.enabled','false'))"""


def validate_transition(before,after,plan,metrics,logical):
    day=plan['day']; old=before.scope(day); new=after.scope(day)
    outside=lambda s: {f for f in s.files if f.day!=day}
    expected=sum(f.records for f in before.files)
    checks={
        'new_snapshot': before.snapshot!=after.snapshot,
        'untouched_other_partition': outside(before)==outside(after),
        'all_target_files_replaced': not ({f.path for f in old}&{f.path for f in new}),
        'physical_records_preserved': all(before.summary()[str(d)]['records']==after.summary()[str(d)]['records'] for d in (1,2)),
        'rewrite_metrics': bool(metrics) and all(m.get('failed_data_files_count')==0 and m.get('removed_delete_files_count',0)==0 for m in metrics) and sum(m['rewritten_data_files_count'] for m in metrics)==len(old) and sum(m['rewritten_bytes_count'] for m in metrics)==sum(f.size for f in old) and sum(m['added_data_files_count'] for m in metrics)==len(new),
        'exact_equivalence': logical['schema_equal'] is True and logical['before_count']==logical['after_count']==expected and logical['removed_rows']==logical['added_rows']==0,
    }
    return checks


def write_new(path, data):
    path=Path(path); path.parent.mkdir(parents=True,exist_ok=True)
    with path.open('x',encoding='utf-8') as f:
        json.dump(data,f,indent=2,allow_nan=False); f.write('\n')
