"""Pure deterministic specification; no Spark dependency."""
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
from itertools import product

TABLE = 'local.lakedoctor.benchmark_transactions'
TARGET = 1048576
SEED = 20261201
HOT_COUNTS = (80, 2, 3, 3, 3, 5, 2, 2)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()


def specification():
    scopes = []
    start = 0
    for i, (rows, batches, distribution) in enumerate(product((120000, 240000), (4, 12), ('uniform', 'skewed'))):
        scopes.append(dict(event_date=(date(2026, 1, 1)+timedelta(days=i)).isoformat(), rows=rows,
                           batches=batches, distribution=distribution, start_id=start, end_id=start+rows))
        start += rows
    return dict(schema_version=1, kind='benchmark_specification', seed=SEED, table=TABLE,
                target_file_bytes=TARGET, scopes=scopes, total_rows=start)


def batch_ranges(spec, batch):
    if type(batch) is not int or not 0 <= batch < max(s['batches'] for s in spec['scopes']):
        raise ValueError('invalid batch index')
    return [(s, s['start_id'] + batch*s['rows']//s['batches'],
             s['start_id'] + (batch+1)*s['rows']//s['batches']) for s in spec['scopes'] if batch < s['batches']]


def key_sql(id_col, distribution, seed=SEED):
    if distribution not in ('uniform','skewed') or id_col not in ('id','transaction_id') or type(seed) is not int:
        raise ValueError('invalid key specification')
    broad = f'pmod(xxhash64({id_col}, CAST({seed} AS BIGINT), 11), 10000) + 1'
    if distribution == 'uniform':
        return broad
    return (f'CASE WHEN pmod(xxhash64({id_col}, CAST({seed} AS BIGINT), 23), 10) < 9 '
            f'THEN pmod(xxhash64({id_col}, CAST({seed} AS BIGINT), 37), 1000) + 1 ELSE {broad} END')


def payload_sql(id_col, seed=SEED):
    if id_col not in ('id','transaction_id') or type(seed) is not int:
        raise ValueError('invalid payload specification')
    return f"sha2(concat(CAST({seed} AS STRING), ':', CAST({id_col} AS STRING)), 256)"


def workload(spec):
    queries = [dict(query_id=f'q{i+1:02}', sql=f"SELECT COUNT(*) FROM {TABLE} WHERE event_date = DATE '{s['event_date']}' AND customer_id BETWEEN 100 AND 200") for i,s in enumerate(spec['scopes'])]
    queries.extend([dict(query_id='q09',sql=f'SELECT COUNT(*) FROM {TABLE} WHERE customer_id = 100'),
                    dict(query_id='q10',sql=f'SELECT COUNT(*) FROM {TABLE}')])
    anchor=datetime(2026,11,30,tzinfo=timezone.utc)
    def events(label, start, counts):
        # Interleave query classes deterministically rather than confounding class with event age.
        ids=[]
        remaining=list(counts)+[10,10]
        while any(remaining):
            for i,n in enumerate(remaining):
                if n:
                    ids.append(queries[i]['query_id']); remaining[i]-=1
        return [dict(event_id=f'{label}-{i:03}',query_id=q,observed_at=(start+timedelta(seconds=(i+1)*604800//(len(ids)+1))).isoformat()) for i,q in enumerate(ids)]
    baseline=events('baseline',anchor-timedelta(days=14),HOT_COUNTS)
    recent=events('recent',anchor-timedelta(days=7),HOT_COUNTS)
    schedule=dict(table=TABLE,as_of=anchor.isoformat(),evidence_kind='synthetic',config=dict(window_days=7,half_life_days=3,min_usable=10,min_coverage=.8,drift_threshold=.2),scenarios={'training':{'events':baseline+recent}})
    heldout=dict(schema_version=1,kind='synthetic_heldout_workload',table=TABLE,training_cutoff=anchor.isoformat(),scenarios={'stable':{'events':events('heldout-stable',anchor,HOT_COUNTS)},'drift':{'events':events('heldout-drift',anchor,tuple(reversed(HOT_COUNTS)))}})
    schema=dict(table=TABLE,columns={'event_date':'date','customer_id':'integer'})
    return schema,queries,schedule,heldout
