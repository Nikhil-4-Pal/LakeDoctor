"""Analyze an explicit JSONL workload file without executing or retaining raw SQL."""
import argparse
import json
import sys
from collections import Counter
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from lakedoctor.workload.sql_analysis import analyze_sql


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input', required=True, type=Path)
    p.add_argument('--schema', required=True, type=Path)
    p.add_argument('--output', required=True, type=Path)
    args = p.parse_args()
    schema = json.loads(args.schema.read_text())
    records, seen = [], set()
    for line in args.input.read_text().splitlines():
        if not line.strip(): continue
        item = json.loads(line)
        qid = item['query_id']
        if not isinstance(qid,str) or not qid.strip() or qid in seen:
            raise ValueError('query_id must be a unique nonempty string')
        seen.add(qid)
        records.append({'query_id':qid, **analyze_sql(item['sql'], **schema)})
    report = {'schema_version':1,'dialect':'spark','status_counts':dict(Counter(r['status'] for r in records)),
              'observations':records,'limitations':['Input records are submitted statements, not verified successful executions.',
              'Declared schema must be verified externally. Exact case-sensitive identifier matching.',
              'Literal values are retained and may be sensitive. Raw SQL is not persisted.',
              'Range constraints are not physical scan or billing metrics.']}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('x', encoding='utf-8') as f:
        json.dump(report,f,indent=2)
        f.write('\n')
    print(json.dumps(report['status_counts'],sort_keys=True))
    print(f'Report: {args.output}')

if __name__ == '__main__': main()
