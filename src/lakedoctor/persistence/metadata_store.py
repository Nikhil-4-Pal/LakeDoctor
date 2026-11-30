"""Versioned, append-only ingestion of M01 metadata reports into DuckDB."""
import hashlib
import json
from pathlib import Path
from contextlib import closing

COUNTERS = ('data_files', 'data_bytes', 'physical_data_records', 'small_files',
            'small_file_bytes', 'delete_files', 'delete_bytes', 'delete_records',
            'unknown_content_files')

def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def integer(value, name, minimum=0):
    if type(value) is not int or not minimum <= value <= 2**63-1:
        raise ValueError(f'Invalid {name}: expected integer >= {minimum} within BIGINT')
    return value


def validate_report(report):
    """Validate counters and scope grain before any database writes."""
    if type(report.get('schema_version')) is not int or report['schema_version'] != 1 or report.get('mode') != 'read_only_metadata':
        raise ValueError('Unsupported inspection report schema or mode')
    if not isinstance(report.get('table'), str) or not report['table'].strip():
        raise ValueError('Missing table identifier')
    sid = report.get('snapshot_id')
    if not isinstance(sid, str) or not sid.isascii() or not sid.isdigit() or str(int(sid)) != sid:
        raise ValueError('Snapshot ID must be a canonical decimal string')
    integer(int(sid), 'snapshot_id', 1)
    thresholds = report['thresholds']
    integer(thresholds['target_file_bytes'], 'target_file_bytes', 1)
    integer(thresholds['small_file_bytes'], 'small_file_bytes', 1)
    totals = report['totals']
    scopes = report['scopes']
    if not isinstance(scopes, list):
        raise ValueError('Scopes must be a list')
    seen = set()
    for row in [totals, *scopes]:
        for field in COUNTERS:
            integer(row[field], field)
        if row['small_files'] > row['data_files'] or row['small_file_bytes'] > row['data_bytes']:
            raise ValueError('Small-file metrics exceed data-file totals')
    for scope in scopes:
        integer(scope['spec_id'], 'spec_id')
        if not isinstance(scope['partition'], dict):
            raise ValueError('Partition must be an object')
        key = (scope['spec_id'], canonical(scope['partition']))
        if key in seen:
            raise ValueError('Duplicate partition scope')
        seen.add(key)
        for flag in ('fragmentation_signal', 'unsupported_content'):
            if type(scope[flag]) is not bool:
                raise ValueError(f'Invalid {flag}')
    for field in COUNTERS:
        if totals[field] != sum(s[field] for s in scopes):
            raise ValueError(f'Scope totals disagree: {field}')
    if integer(totals['scope_count'], 'scope_count') != len(scopes):
        raise ValueError('Scope count mismatch')
    if integer(totals['fragmented_scope_count'], 'fragmented_scope_count') != sum(s['fragmentation_signal'] for s in scopes):
        raise ValueError('Fragmented scope count mismatch')
    # Canonicalize scope order for semantically identical reimports.
    normalized = dict(report, scopes=sorted(scopes, key=lambda s: (s['spec_id'], canonical(s['partition']))))
    canonical(normalized)
    return normalized


SCHEMA = '''
CREATE TABLE IF NOT EXISTS ld_schema (version INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS inspections (
    inspection_id VARCHAR PRIMARY KEY,
    source_id VARCHAR NOT NULL,
    table_name VARCHAR NOT NULL,
    snapshot_id VARCHAR NOT NULL,
    target_file_bytes BIGINT NOT NULL,
    small_file_threshold_bytes BIGINT NOT NULL,
    report_sha256 VARCHAR NOT NULL,
    imported_at TIMESTAMPTZ DEFAULT current_timestamp,
    data_files BIGINT NOT NULL,
    data_bytes BIGINT NOT NULL,
    physical_data_records BIGINT NOT NULL,
    small_files BIGINT NOT NULL,
    small_file_bytes BIGINT NOT NULL,
    delete_files BIGINT NOT NULL,
    delete_bytes BIGINT NOT NULL,
    delete_records BIGINT NOT NULL,
    unknown_content_files BIGINT NOT NULL,
    scope_count BIGINT NOT NULL,
    fragmented_scope_count BIGINT NOT NULL,
    report_json VARCHAR NOT NULL,
    UNIQUE(source_id, table_name, snapshot_id, target_file_bytes, small_file_threshold_bytes)
);
CREATE TABLE IF NOT EXISTS inspection_scopes (
    inspection_id VARCHAR NOT NULL REFERENCES inspections(inspection_id),
    spec_id BIGINT NOT NULL,
    partition_json VARCHAR NOT NULL,
    data_files BIGINT NOT NULL,
    data_bytes BIGINT NOT NULL,
    physical_data_records BIGINT NOT NULL,
    small_files BIGINT NOT NULL,
    small_file_bytes BIGINT NOT NULL,
    delete_files BIGINT NOT NULL,
    delete_bytes BIGINT NOT NULL,
    delete_records BIGINT NOT NULL,
    unknown_content_files BIGINT NOT NULL,
    fragmentation_signal BOOLEAN NOT NULL,
    unsupported_content BOOLEAN NOT NULL,
    PRIMARY KEY (inspection_id, spec_id, partition_json)
);
'''


def initialize(con):
    con.execute('CREATE TABLE IF NOT EXISTS ld_schema (version INTEGER PRIMARY KEY)')
    versions = con.execute('SELECT version FROM ld_schema').fetchall()
    if versions and versions != [(1,)]:
        raise ValueError(f'Unsupported database schema: {versions}')
    for statement in SCHEMA.split(';'):
        if statement.strip():
            con.execute(statement)
    if not versions:
        con.execute('INSERT INTO ld_schema VALUES (1)')


def ingest_reports(database, source_id, reports):
    """Atomic batch insert. Same natural key + different report is a conflict."""
    import duckdb
    if not isinstance(source_id, str) or not source_id.strip():
        raise ValueError('source_id is required')
    normalized = [validate_report(r) for r in reports]
    if not normalized:
        raise ValueError('At least one report is required')
    Path(database).parent.mkdir(parents=True, exist_ok=True)
    results = []
    with closing(duckdb.connect(str(database))) as con:
        con.execute('BEGIN TRANSACTION')
        try:
            initialize(con)
            for r in normalized:
                t, thresholds = r['totals'], r['thresholds']
                key = [source_id, r['table'], r['snapshot_id'], thresholds['target_file_bytes'], thresholds['small_file_bytes']]
                inspection_id, sha = digest(key), digest(r)
                existing = con.execute('SELECT report_sha256 FROM inspections WHERE inspection_id = ?', [inspection_id]).fetchone()
                if existing:
                    if existing[0] != sha:
                        raise ValueError(f'Conflicting report for inspection {inspection_id}')
                    results.append({'inspection_id': inspection_id, 'snapshot_id': r['snapshot_id'], 'status': 'unchanged'})
                    continue
                values = [inspection_id, *key, sha, *[t[k] for k in COUNTERS], t['scope_count'], t['fragmented_scope_count'], canonical(r)]
                columns = ['inspection_id', 'source_id', 'table_name', 'snapshot_id', 'target_file_bytes', 'small_file_threshold_bytes', 'report_sha256', *COUNTERS, 'scope_count', 'fragmented_scope_count', 'report_json']
                con.execute(f"INSERT INTO inspections ({','.join(columns)}) VALUES ({','.join('?' for _ in values)})", values)
                rows = [[inspection_id, s['spec_id'], canonical(s['partition']), *[s[k] for k in COUNTERS], s['fragmentation_signal'], s['unsupported_content']] for s in r['scopes']]
                if rows:
                    con.executemany(f"INSERT INTO inspection_scopes VALUES ({','.join('?' for _ in rows[0])})", rows)
                results.append({'inspection_id': inspection_id, 'snapshot_id': r['snapshot_id'], 'status': 'inserted'})
            con.execute('COMMIT')
        except BaseException:
            con.execute('ROLLBACK')
            raise
    return results


def fetch_dicts(con, sql, params=()):
    cur = con.execute(sql, params)
    columns = [col[0] for col in cur.description]
    return [dict(zip(columns, row)) for row in cur.fetchall()]


def list_inspections(database):
    import duckdb
    with closing(duckdb.connect(str(database), read_only=True)) as con:
        return fetch_dicts(con, '''SELECT inspection_id, source_id, table_name, snapshot_id,
            target_file_bytes, small_file_threshold_bytes, data_files, data_bytes,
            physical_data_records, small_files, fragmented_scope_count, scope_count
            FROM inspections ORDER BY source_id, table_name, snapshot_id, target_file_bytes, small_file_threshold_bytes''')


def compare_inspections(database, before_id, after_id):
    import duckdb
    with closing(duckdb.connect(str(database), read_only=True)) as con:
        rows = [fetch_dicts(con, 'SELECT * FROM inspections WHERE inspection_id = ?', [i]) for i in (before_id, after_id)]
        if any(len(r) != 1 for r in rows):
            raise ValueError('Unknown inspection ID')
        b, a = rows[0][0], rows[1][0]
        for key in ('source_id', 'table_name', 'target_file_bytes', 'small_file_threshold_bytes'):
            if b[key] != a[key]:
                raise ValueError(f'Cannot compare different {key} values')
        fields = (*COUNTERS, 'scope_count', 'fragmented_scope_count')
        return {'before_snapshot': b['snapshot_id'], 'after_snapshot': a['snapshot_id'],
                'before': {k: b[k] for k in fields}, 'after': {k: a[k] for k in fields},
                'delta_after_minus_before': {k: a[k]-b[k] for k in fields},
                'limitation': 'Physical metadata differences do not establish logical equality or storage billing savings.'}
