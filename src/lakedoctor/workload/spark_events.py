"""Extract conservative, job-group-scoped metrics from Spark JSON event logs.

This adapter targets completed, uncompressed logs from controlled workloads.
It deliberately excludes stages shared across different job groups and counts
one successful task per partition in the latest successful stage attempt.
"""
from collections import Counter, defaultdict
import json
from pathlib import Path


def read_events(directory):
    """Read completed non-rolling event logs, plus plain rolling event segments."""
    directory = Path(directory)
    files = sorted(p for p in directory.rglob('*') if p.is_file()
                   and not p.name.startswith('.')
                   and not p.name.startswith('appstatus_')
                   and not p.name.endswith('.inprogress'))
    if not files:
        raise ValueError('No completed Spark event log found')
    for path in files:
        with path.open(encoding='utf-8') as handle:
            for number, line in enumerate(handle, 1):
                if line.strip():
                    try:
                        yield json.loads(line)
                    except (UnicodeError, json.JSONDecodeError) as exc:
                        raise ValueError(f'Invalid event JSON at {path.name}:{number}') from exc


def collect_group_metrics(events, group_ids):
    """Return aggregate metrics for requested group IDs, without raw SQL or plans."""
    requested = set(group_ids)
    jobs = {}
    job_results = {}
    stage_owners = defaultdict(set)
    completed_attempts = defaultdict(set)
    successful_tasks = {}
    event_counts = Counter()
    for event in events:
        kind = event.get('Event', '')
        event_counts[kind] += 1
        if kind == 'SparkListenerJobStart':
            group = (event.get('Properties') or {}).get('spark.jobGroup.id')
            stages = set(event.get('Stage IDs', []))
            jobs[event['Job ID']] = (group, stages)
            for stage in stages:
                stage_owners[stage].add(group)
        elif kind == 'SparkListenerJobEnd':
            job_results[event['Job ID']] = (event.get('Job Result') or {}).get('Result')
        elif kind == 'SparkListenerStageCompleted':
            info = event['Stage Info']
            if not info.get('Failure Reason'):
                completed_attempts[info['Stage ID']].add(info['Stage Attempt ID'])
        elif kind == 'SparkListenerTaskEnd':
            if (event.get('Task End Reason') or {}).get('Reason') != 'Success':
                continue
            info = event['Task Info']
            key = (event['Stage ID'], event['Stage Attempt ID'], info['Index'])
            # Deduplicate successful speculative/repeated attempts.
            if key not in successful_tasks:
                metrics = event.get('Task Metrics')
                successful_tasks[key] = metrics if isinstance(metrics, dict) else None

    result = {}
    for group in sorted(requested):
        group_jobs = {job for job, (owner, _) in jobs.items() if owner == group}
        stages = set().union(*(jobs[job][1] for job in group_jobs))
        shared = {s for s in stages if stage_owners[s] != {group}}
        # A job may reference already-computed stages, which have no newly attributed tasks.
        own = stages - shared
        chosen = {stage: max(completed_attempts[stage]) for stage in own
                  if completed_attempts[stage]}
        aggregate = dict(job_count=len(group_jobs),
                         successful_jobs=sum(job_results.get(j) == 'JobSucceeded' for j in group_jobs),
                         shared_stage_count=len(shared), completed_stage_count=len(chosen),
                         task_count=0, missing_task_metrics=0, input_metric_tasks=0,
                         input_bytes=0, input_records=0, executor_run_ms=0,
                         executor_cpu_ns=0, shuffle_read_bytes=0, shuffle_write_bytes=0,
                         memory_spilled_bytes=0, disk_spilled_bytes=0)
        for (stage, attempt, _index), metrics in successful_tasks.items():
            if chosen.get(stage) != attempt:
                continue
            aggregate['task_count'] += 1
            if metrics is None:
                aggregate['missing_task_metrics'] += 1
                continue
            inputs = metrics.get('Input Metrics')
            if isinstance(inputs, dict) and 'Bytes Read' in inputs:
                aggregate['input_metric_tasks'] += 1
                aggregate['input_bytes'] += inputs['Bytes Read']
                aggregate['input_records'] += inputs.get('Records Read', 0)
            aggregate['executor_run_ms'] += metrics.get('Executor Run Time', 0)
            aggregate['executor_cpu_ns'] += metrics.get('Executor CPU Time', 0)
            read = metrics.get('Shuffle Read Metrics') or {}
            aggregate['shuffle_read_bytes'] += read.get('Remote Bytes Read', 0) + read.get('Local Bytes Read', 0)
            aggregate['shuffle_write_bytes'] += (metrics.get('Shuffle Write Metrics') or {}).get('Shuffle Bytes Written', 0)
            aggregate['memory_spilled_bytes'] += metrics.get('Memory Bytes Spilled', 0)
            aggregate['disk_spilled_bytes'] += metrics.get('Disk Bytes Spilled', 0)
        aggregate['complete'] = (bool(group_jobs) and aggregate['successful_jobs'] == len(group_jobs)
                                 and not shared and aggregate['task_count'] > 0
                                 and aggregate['missing_task_metrics'] == 0)
        result[group] = aggregate
    return result, dict(event_counts)
