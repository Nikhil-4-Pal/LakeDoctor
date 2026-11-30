# M02: Snapshot inspection persistence

DuckDB is a local analytical store, not the Iceberg catalog or source of truth.

- `inspections`: one observation per source identity, table name, snapshot and threshold pair. Source identity is caller-supplied, stable and must uniquely identify the table incarnation/warehouse. Never reuse for recreated tables. IDs are strings, preserving 64-bit snapshot precision.
- `inspection_scopes`: one row per inspection, partition spec and canonical partition JSON. Evolved specs remain distinct.
- `ld_schema`: explicit schema version. No migrations yet.

Ingestion validates additive counters and scope uniqueness, uses a transaction across a batch, preserves a canonical report and content hash, and rejects conflicting reimports. Identical reimports are no-ops. Reports are not trusted attestations of live table state. Import time is not snapshot commit time. Comparison order is caller supplied; snapshot IDs are not chronological. Partition values can be sensitive; keep the database and reports private. Local single-writer usage only. Workload and plan persistence are later increments. No automatic rewrites or billed savings claims.

Dependency: `duckdb==1.4.5`. Install in the existing virtual environment. See `scripts/lakedoctor_store.py --help`.
