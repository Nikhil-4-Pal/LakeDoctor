"""Additive, content-addressed profile persistence alongside M02 metadata."""
from contextlib import closing
from pathlib import Path
from .metadata_store import initialize
from lakedoctor.workload.profiling import canonical, digest


def store_profile(database, source_id, report):
    import duckdb
    if not isinstance(source_id,str) or not source_id.strip(): raise ValueError('source_id required')
    if report.get('schema_version')!=1 or report.get('kind')!='workload_profile': raise ValueError('Unsupported workload profile')
    payload=canonical(report); sha=digest(report); pid=digest([source_id,sha])
    Path(database).parent.mkdir(parents=True,exist_ok=True)
    with closing(duckdb.connect(str(database))) as con:
        con.execute('BEGIN TRANSACTION')
        try:
            initialize(con)
            con.execute('''CREATE TABLE IF NOT EXISTS workload_profiles (
                profile_id VARCHAR PRIMARY KEY, source_id VARCHAR NOT NULL,
                table_name VARCHAR NOT NULL, as_of_utc VARCHAR NOT NULL,
                evidence_kind VARCHAR NOT NULL, profile_gate VARCHAR NOT NULL,
                js_divergence_bits DOUBLE, report_sha256 VARCHAR NOT NULL,
                report_json VARCHAR NOT NULL, imported_at TIMESTAMPTZ DEFAULT current_timestamp)''')
            existing=con.execute('SELECT report_json FROM workload_profiles WHERE profile_id=?',[pid]).fetchone()
            if existing and existing[0]!=payload: raise ValueError('Profile digest conflict')
            if not existing:
                con.execute('''INSERT INTO workload_profiles (profile_id,source_id,table_name,as_of_utc,evidence_kind,profile_gate,js_divergence_bits,report_sha256,report_json) VALUES (?,?,?,?,?,?,?,?,?)''',
                    [pid,source_id,report['table'],report['as_of'],report['evidence_kind'],report['profile_gate'],report['js_divergence_bits'],sha,payload])
            con.execute('COMMIT')
        except BaseException:
            con.execute('ROLLBACK'); raise
    return {'profile_id':pid,'status':'unchanged' if existing else 'inserted'}
