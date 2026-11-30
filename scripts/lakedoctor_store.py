"""Manage the local analytical store independently of Spark."""
import argparse
import json
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from lakedoctor.persistence.metadata_store import ingest_reports, list_inspections, compare_inspections


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', default='artifacts/lakedoctor.duckdb')
    subs = parser.add_subparsers(dest='command', required=True)
    ingest = subs.add_parser('ingest')
    ingest.add_argument('--source-id', required=True)
    ingest.add_argument('reports', nargs='+', type=Path)
    subs.add_parser('list')
    compare = subs.add_parser('compare')
    compare.add_argument('--before', required=True)
    compare.add_argument('--after', required=True)
    args = parser.parse_args()
    if args.command == 'ingest':
        result = ingest_reports(args.db, args.source_id, [json.loads(p.read_text(encoding='utf-8')) for p in args.reports])
    elif args.command == 'list':
        result = list_inspections(args.db)
    else:
        result = compare_inspections(args.db, args.before, args.after)
    print(json.dumps(result, indent=2))

if __name__ == '__main__':
    main()
