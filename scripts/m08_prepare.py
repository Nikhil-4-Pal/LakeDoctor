"""Idempotently apply the already validated LD-001 compatibility fix."""
from pathlib import Path
p = Path(__file__).resolve().parents[1] / 'src/lakedoctor/diagnostics/iceberg.py'
old = "files = spark.read.format('iceberg').option('snapshot-id', str(snapshot_id)).load(f'{table}.files')"
new = 'files = spark.sql(f"SELECT * FROM {table}.files VERSION AS OF {int(snapshot_id)}")'
s = p.read_text()
if s.count(old) == 1:
    p.write_text(s.replace(old, new)); print('LD-001 fix applied')
elif old not in s and 'VERSION AS OF' in s and '{table}.files' in s:
    print('LD-001 SQL time travel already present')
else:
    raise SystemExit('Unexpected source; inspect diagnostics/iceberg.py manually before proceeding')
