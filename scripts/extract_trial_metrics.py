#!/usr/bin/env python3
"""Extract per-trial Spark 3.3.1 task metrics from ChEMBL benchmark event logs.

Usage:
  python3 scripts/extract_trial_metrics.py /path/to/RUN_DIR

Reads trials.csv, events/*, and writes trial_metrics.csv, trial_metrics.json.
Job-group -> Spark jobs -> stages -> successful task attempts is the attribution
path. Does NOT equate broadcast-plan nodes with measured broadcast build costs.
"""
import argparse
import csv
from collections import defaultdict
import glob
import json
from pathlib import Path
import re
import sys

JOB_START = 'SparkListenerJobStart'
TASK_END = 'SparkListenerTaskEnd'
STAGE_SUBMITTED = 'SparkListenerStageSubmitted'
STAGE_COMPLETED = 'SparkListenerStageCompleted'
ADAPTIVE_UPDATE = 'org.apache.spark.sql.execution.ui.SparkListenerSQLAdaptiveExecutionUpdate'
SQL_START = 'org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart'
BYTES = ('shuffle_read_bytes', 'shuffle_write_bytes', 'memory_spill_bytes', 'disk_spill_bytes')

DRIVER_ACCUM = 'org.apache.spark.sql.execution.ui.SparkListenerDriverAccumUpdates'
BROADCAST_TABLE_ROWS = {2921148: 'molecule_dictionary', 18552: 'target_dictionary', 101100: 'docs'}
BROADCAST_FIELDS = ('data size', 'number of output rows', 'time to collect', 'time to build', 'time to broadcast')


def parse_accum_updates(event):
    result = {}
    for pair in event.get('accumUpdates', []):
        if isinstance(pair, (tuple, list)) and len(pair) >= 2:
            try:
                result[str(pair[0])] = int(pair[1])
            except (TypeError, ValueError):
                continue
    return result


def walk_broadcasts(root):
    stack = [root]
    while stack:
        node = stack.pop()
        if not isinstance(node, dict):
            continue
        if 'BroadcastExchange' in str(node.get('nodeName', '')):
            yield node
        stack.extend(reversed(node.get('children') or []))


def broadcast_evidence(sql_id, plan, accumulator_values):
    nodes = []
    for node in walk_broadcasts(plan):
        by_name = {}
        for metric in node.get('metrics', []):
            name = metric.get('name', '')
            if name in BROADCAST_FIELDS:
                aid = str(metric.get('accumulatorId', ''))
                by_name[name] = {'accumulator_id': aid, 'raw_value': accumulator_values.get(aid)}
        n = (by_name.get('number of output rows') or {}).get('raw_value')
        nodes.append({
            'node_name': node.get('nodeName'),
            'table_by_row_count': BROADCAST_TABLE_ROWS.get(n, 'unclassified'),
            'metrics': by_name,
        })
    return {'sql_execution_id': sql_id, 'operators': nodes}



def make_int(v):
    try:
        return int(v or 0)
    except (ValueError, TypeError):
        return 0


def get_props(event):
    props = event.get('Properties') or {}
    if isinstance(props, dict):
        return props
    # Some event-log encodings serialize properties as key/value arrays.
    if isinstance(props, list):
        out = {}
        for entry in props:
            if isinstance(entry, list) and len(entry) == 2:
                out[str(entry[0])] = entry[1]
            elif isinstance(entry, dict):
                if 'key' in entry:
                    out[str(entry['key'])] = entry.get('value')
        return out
    return {}


def read_events(event_dir):
    paths = sorted(p for p in Path(event_dir).iterdir() if p.is_file() and not p.name.startswith('.'))
    if not paths:
        raise RuntimeError('No Spark event files found in ' + str(event_dir))
    for path in paths:
        with path.open('r', encoding='utf-8', errors='replace') as fh:
            for line_no, line in enumerate(fh, 1):
                try:
                    obj = json.loads(line)
                    if isinstance(obj, dict):
                        yield obj
                except json.JSONDecodeError:
                    print('WARNING: malformed event JSON: {}:{}'.format(path.name, line_no), file=sys.stderr)


def task_values(event):
    metrics = event.get('Task Metrics') or {}
    rd = metrics.get('Shuffle Read Metrics') or {}
    wr = metrics.get('Shuffle Write Metrics') or {}
    return {
        'shuffle_read_bytes': make_int(rd.get('Local Bytes Read')) + make_int(rd.get('Remote Bytes Read')),
        'shuffle_write_bytes': make_int(wr.get('Shuffle Bytes Written')),
        'memory_spill_bytes': make_int(metrics.get('Memory Bytes Spilled')),
        'disk_spill_bytes': make_int(metrics.get('Disk Bytes Spilled')),
    }


def get_sql_id(job_start):
    props = get_props(job_start)
    val = props.get('spark.sql.execution.id')
    try:
        return int(val)
    except (ValueError, TypeError):
        return None


def condensed_join_lines(plan):
    # Restrict to operator tree, not a verbose operator glossary repeating nodes.
    tree = plan.split('\n\n', 1)[0]
    out = []
    for line in tree.splitlines():
        if re.search(r'(BroadcastHashJoin|SortMergeJoin|ShuffledHashJoin)', line):
            out.append(line.strip()[:220])
    return out


def extract(run_dir):
    rows_path = run_dir / 'trials.csv'
    with rows_path.open(newline='') as fh:
        trials = list(csv.DictReader(fh))
    if not trials:
        raise RuntimeError('No trials in ' + str(rows_path))
    event_dir = run_dir / 'events'
    # One tuple per job, including the associated stage IDs. Stages can be
    # repeated across Spark jobs; we intentionally deduplicate them below.
    jobs = []
    task_attempts = defaultdict(list)
    adaptive_plans = {}
    adaptive_plan_nodes = {}
    driver_accumulator_updates = defaultdict(dict)
    sql_descriptions = {}
    count_events = defaultdict(int)
    submitted_stages = set()
    completed_stages = set()
    for event in read_events(event_dir):
        typ = event.get('Event', '')
        count_events[typ] += 1
        if typ == JOB_START:
            props = get_props(event)
            group = props.get('spark.jobGroup.id') or ''
            jobs.append({
                'job_id': make_int(event.get('Job ID')),
                'group': str(group),
                'sql_id': get_sql_id(event),
                'stages': [make_int(s) for s in (event.get('Stage IDs') or [])],
            })
        elif typ == STAGE_SUBMITTED:
            info = event.get('Stage Info') or {}
            submitted_stages.add(make_int(info.get('Stage ID')))
        elif typ == STAGE_COMPLETED:
            info = event.get('Stage Info') or {}
            completed_stages.add(make_int(info.get('Stage ID')))
        elif typ == TASK_END:
            task = event.get('Task Info') or {}
            # Keep successful task attempts only. Failed attempts will be
            # reported separately but not counted as successful work.
            stage = make_int(event.get('Stage ID'))
            attempt = make_int(event.get('Stage Attempt ID'))
            index = make_int(task.get('Index'))
            reason = event.get('Task End Reason') or {}
            successful = isinstance(reason, dict) and reason.get('Reason') == 'Success'
            task_attempts[(stage, attempt, index)].append((
                successful, make_int(task.get('Finish Time')),
                make_int(task.get('Task ID')), task_values(event)
            ))
        elif typ == ADAPTIVE_UPDATE:
            try:
                sql_id = int(event.get('executionId'))
            except (ValueError, TypeError):
                continue
            adaptive_plans[sql_id] = event.get('physicalPlanDescription') or ''
            if isinstance(event.get('sparkPlanInfo'), dict):
                adaptive_plan_nodes[sql_id] = event['sparkPlanInfo']
        elif typ == DRIVER_ACCUM:
            try:
                sql_id = int(event.get('executionId'))
            except (ValueError, TypeError):
                continue
            driver_accumulator_updates[sql_id].update(parse_accum_updates(event))
        elif typ == SQL_START:
            try:
                sql_id = int(event.get('executionId'))
                sql_descriptions[sql_id] = event.get('description', '')
            except (ValueError, TypeError):
                pass

    by_group = defaultdict(list)
    stage_groups = defaultdict(set)
    for job in jobs:
        if job['group']:
            by_group[job['group']].append(job)
            for stage in job['stages']:
                stage_groups[stage].add(job['group'])

    # A stage is counted once per trial regardless of how many Spark jobs
    # reference it; within each stage, count only one successful attempt per
    # (attempt, task index), preferring the latest successful Task ID.
    stage_totals = defaultdict(lambda: {k: 0 for k in BYTES})
    stage_task_counts = defaultdict(int)
    stage_failed_attempts = defaultdict(int)
    for (stage, attempt, index), records in task_attempts.items():
        okay = [r for r in records if r[0]]
        if not okay:
            stage_failed_attempts[stage] += len(records)
            continue
        selected = max(okay, key=lambda r: (r[1], r[2]))
        stage_task_counts[stage] += 1
        for metric, value in selected[3].items():
            stage_totals[stage][metric] += value
        stage_failed_attempts[stage] += len(records) - len(okay)

    fields = [
        'trial_id', 'phase', 'strategy', 'status', 'elapsed_s', 'job_group',
        'job_count', 'stage_count', 'successful_task_count', 'failed_task_attempts',
        *BYTES, 'sql_execution_ids', 'has_completed_aqe_plan',
        'broadcast_hash_join_count', 'sort_merge_join_count',
        'docs_broadcast_bytes', 'docs_broadcast_collect_ms',
        'docs_broadcast_build_ms', 'docs_broadcast_send_ms',
        'docs_broadcast_metric_status',
        'shared_stage_ids', 'skipped_or_unsubmitted_stage_ids', 'unattributed_stage_ids', 'attribution_status',
    ]
    out = []
    details = []
    for trial in trials:
        group = trial.get('job_group', '')
        jlist = by_group.get(group, [])
        stage_ids = sorted({sid for job in jlist for sid in job['stages']})
        sql_ids = sorted({job['sql_id'] for job in jlist if job['sql_id'] is not None})
        # JobStart lists all stage dependencies, including stages AQE skipped.
        # Only a submitted stage with no successful task needs review.
        skipped_stages = [sid for sid in stage_ids if sid not in submitted_stages]
        stages_missing_task = [sid for sid in stage_ids if sid in submitted_stages and sid not in stage_task_counts]
        shared_stages = [sid for sid in stage_ids if len(stage_groups[sid]) > 1]
        agg = {k: sum(stage_totals[sid][k] for sid in stage_ids) for k in BYTES}
        # We cannot infer which SQL execution belongs to a write by order;
        # attribution comes from job properties, and plans may be partial.
        valid_plans = [adaptive_plans[sid] for sid in sql_ids if adaptive_plans.get(sid)]
        # Only summarize ONE plan per SQL execution, so repeated AQE snapshots
        # do not artificially inflate operator counts.
        join_lines = [condensed_join_lines(plan) for plan in valid_plans]
        broadcast_count = sum(sum('BroadcastHashJoin' in l for l in lines) for lines in join_lines)
        sort_count = sum(sum('SortMergeJoin' in l for l in lines) for lines in join_lines)
        broadcasts = [broadcast_evidence(sql_id, adaptive_plan_nodes[sql_id],
                                          driver_accumulator_updates.get(sql_id, {}))
                      for sql_id in sql_ids if sql_id in adaptive_plan_nodes]
        docs = [node for evidence in broadcasts for node in evidence['operators']
                if node['table_by_row_count'] == 'docs']
        docs_fields = {
            'docs_broadcast_bytes': 'data size',
            'docs_broadcast_collect_ms': 'time to collect',
            'docs_broadcast_build_ms': 'time to build',
            'docs_broadcast_send_ms': 'time to broadcast',
        }
        docs_data = {}
        for out_key, metric_name in docs_fields.items():
            values = [node['metrics'].get(metric_name, {}).get('raw_value') for node in docs]
            docs_data[out_key] = values[0] if len(values) == 1 and values[0] is not None else ''
        if not docs:
            docs_status = 'NO_DOCS_BROADCAST_METRICS'
        elif len(docs) != 1:
            docs_status = 'AMBIGUOUS_DOCS_BROADCAST_OPERATORS'
        elif any(val == '' for val in docs_data.values()):
            docs_status = 'INCOMPLETE_DOCS_ACCUMULATOR_VALUES'
        else:
            docs_status = 'OK'
        problems = []
        if not jlist:
            problems.append('NO_JOB_GROUP_MATCH')
        if shared_stages:
            problems.append('STAGES_SHARED_ACROSS_TRIALS')
        if stages_missing_task:
            problems.append('STAGES_WITHOUT_SUCCESSFUL_TASKS')
        if not valid_plans:
            problems.append('NO_ADAPTIVE_PLAN_MAPPED')
        row = {
            'trial_id': trial.get('trial_id', ''),
            'phase': trial.get('phase', ''),
            'strategy': trial.get('strategy', ''),
            'status': trial.get('status', ''),
            'elapsed_s': trial.get('elapsed_s', ''),
            'job_group': group,
            'job_count': len(jlist),
            'stage_count': len(stage_ids),
            'successful_task_count': sum(stage_task_counts[sid] for sid in stage_ids),
            'failed_task_attempts': sum(stage_failed_attempts[sid] for sid in stage_ids),
            **agg,
            **docs_data,
            'docs_broadcast_metric_status': docs_status,
            'sql_execution_ids': ';'.join(map(str, sql_ids)),
            'has_completed_aqe_plan': 'YES' if valid_plans else 'NO',
            'broadcast_hash_join_count': broadcast_count,
            'sort_merge_join_count': sort_count,
            'shared_stage_ids': ';'.join(map(str, shared_stages)),
            'skipped_or_unsubmitted_stage_ids': ';'.join(map(str, skipped_stages)),
            'unattributed_stage_ids': ';'.join(map(str, stages_missing_task)),
            'attribution_status': 'OK' if not problems else ';'.join(problems),
        }
        out.append(row)
        details.append({
            'trial_id': row['trial_id'],
            'spark_job_ids': [j['job_id'] for j in jlist],
            'spark_stage_ids': stage_ids,
            'sql_execution_ids': sql_ids,
            'sql_descriptions': {str(i): sql_descriptions.get(i, '') for i in sql_ids},
            'join_lines_from_latest_adaptive_plans': join_lines,
            'broadcast_operators': broadcasts,
            'warnings': problems,
            'skipped_or_unsubmitted_stage_ids': skipped_stages,
            'submitted_stage_ids': sorted(set(stage_ids) & submitted_stages),
            'completed_stage_ids': sorted(set(stage_ids) & completed_stages),
        })

    with (run_dir / 'trial_metrics.csv').open('w', newline='') as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        writer.writerows(out)
    output = {
        'run_dir': str(run_dir),
        'method': 'JobStart jobGroup -> stage IDs -> latest successful TaskEnd metrics; one stage per trial',
        'excludes': 'Validation jobs lacking trial job group, non-successful task attempts; unknown broadcast metrics',
        'warning': 'AQE-skipped stages are reported. Broadcast operators are identified by exact validated ChEMBL table row counts; confirm identity for each workload. SQL broadcast timings are milliseconds and must not be added to elapsed time.',
        'trials': out,
        'trial_job_and_plan_evidence': details,
    }
    (run_dir / 'trial_metrics.json').write_text(json.dumps(output, indent=2))
    print('Run:', run_dir)
    print('Trial rows:', len(out), '| Spark jobs:', len(jobs), '| task-end events:', count_events[TASK_END])
    print('Broadcast metrics are matched via completed AQE operator accumulator IDs and source row counts.')
    for row in out:
        print('{trial_id}: {attribution_status} | jobs={job_count} stages={stage_count} tasks={successful_task_count} skipped={skipped_or_unsubmitted_stage_ids} '
              '| read={shuffle_read_bytes} write={shuffle_write_bytes} spillMem={memory_spill_bytes} spillDisk={disk_spill_bytes} '
              '| sql={sql_execution_ids} | docs={docs_broadcast_metric_status} bytes={docs_broadcast_bytes} build_ms={docs_broadcast_build_ms}'.format(**row))
    print('Saved:', run_dir / 'trial_metrics.csv')
    print('Saved:', run_dir / 'trial_metrics.json')
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('run_dir', type=Path)
    args = parser.parse_args()
    if not args.run_dir.is_dir():
        parser.error('Run directory does not exist')
    rows = extract(args.run_dir)
    if not all(row['attribution_status'] == 'OK' for row in rows):
        print('REVIEW REQUIRED: at least one trial lacks complete, unique attribution.', file=sys.stderr)
        return 2
    return 0


if __name__ == '__main__':
    sys.exit(main())
