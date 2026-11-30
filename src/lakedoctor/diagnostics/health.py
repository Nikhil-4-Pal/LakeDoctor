"""Pure aggregation of snapshot-scoped file metadata summaries."""
import json


def summarize(groups, *, target_bytes, small_bytes):
    """Accept one aggregate row per (spec_id, partition, content)."""
    if not 0 < small_bytes <= target_bytes:
        raise ValueError('Require 0 < small_bytes <= target_bytes')
    scopes = {}
    seen = set()
    for row in groups:
        spec, partition, content = row['spec_id'], row['partition_json'], row['content']
        partition = json.loads(partition) if partition is not None else None
        key = (int(spec), json.dumps(partition, sort_keys=True))
        if (key, content) in seen:
            raise ValueError('Duplicate aggregate group')
        seen.add((key, content))
        scope = scopes.setdefault(key, dict(spec_id=key[0], partition=partition,
            data_files=0, data_bytes=0, physical_data_records=0, small_files=0,
            small_file_bytes=0, min_data_file_bytes=None, max_data_file_bytes=None,
            delete_files=0, delete_bytes=0, delete_records=0, unknown_content_files=0))
        n, size, records = (int(row[k]) for k in ('files', 'bytes', 'records'))
        if n <= 0 or size < 0 or records < 0:
            raise ValueError('Invalid aggregate counters')
        if content == 0:
            small, small_size, lo, hi = (int(row[k]) for k in ('small_files', 'small_bytes', 'min_bytes', 'max_bytes'))
            if not (0 <= small <= n and 0 <= small_size <= size and 0 <= lo <= hi <= size and n*lo <= size <= n*hi):
                raise ValueError('Invalid data file counters')
            scope.update(data_files=n, data_bytes=size, physical_data_records=records,
                         small_files=small, small_file_bytes=small_size,
                         min_data_file_bytes=lo, max_data_file_bytes=hi)
        elif content in (1, 2):
            scope['delete_files'] += n
            scope['delete_bytes'] += size
            scope['delete_records'] += records
        else:
            scope['unknown_content_files'] += n
    result = []
    for key in sorted(scopes):
        s = scopes[key]
        n = s['data_files']
        s['mean_data_file_bytes'] = s['data_bytes']/n if n else None
        s['small_file_fraction'] = s['small_files']/n if n else None
        s['idealized_file_count'] = (s['data_bytes'] + target_bytes - 1)//target_bytes if n else 0
        # Diagnostic signal only: not an execution recommendation.
        s['fragmentation_signal'] = (s['small_files'] >= 2 and n > s['idealized_file_count'])
        s['unsupported_content'] = bool(s['delete_files'] or s['unknown_content_files'])
        result.append(s)
    fields = ('data_files','data_bytes','physical_data_records','small_files','small_file_bytes','delete_files','delete_bytes','delete_records','unknown_content_files')
    totals = {k: sum(s[k] for s in result) for k in fields}
    n = totals['data_files']
    totals['mean_data_file_bytes'] = totals['data_bytes']/n if n else None
    totals['small_file_fraction'] = totals['small_files']/n if n else None
    totals['scope_count'] = len(result)
    totals['fragmented_scope_count'] = sum(s['fragmentation_signal'] for s in result)
    return {'thresholds': {'target_file_bytes':target_bytes, 'small_file_bytes':small_bytes}, 'totals':totals, 'scopes':result}
