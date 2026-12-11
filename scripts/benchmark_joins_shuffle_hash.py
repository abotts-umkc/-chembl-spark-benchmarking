#!/usr/bin/env python3
"""ChEMBL 37: seven-table default-vs-docs-broadcast write benchmark.

Spark 3.3.1 / Python 3.10; same code for Abigail (wide) and Matt (narrow).
One size per invocation. Writes private run evidence and deletes only OWN output
Parquet directories after successful, untimed row-count validation.

Example validation:
  spark-submit --master 'local[8]' --driver-memory 16g scripts/benchmark_joins.py \
    --width narrow --size 10 --strategies both --warmups 1 --repeats 1 --dev-limit 1000

Full measured runs are allowed only after checking smoke+dev results and plans.
"""
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import time
import traceback

from pyspark.sql import SparkSession, functions as F

DEFAULT_ROOT = '/home/albdmc/chembl_project/data/parquet_benchmark_v1'
TABLES = ('activities', 'assays', 'molecule_dictionary', 'target_dictionary',
          'compound_structures', 'compound_properties', 'docs')
NARROW = {
    'activities': ('activity_id', 'assay_id', 'molregno', 'doc_id', 'standard_type'),
    'assays': ('assay_id', 'tid', 'assay_type'),
    'molecule_dictionary': ('molregno', 'chembl_id'),
    'target_dictionary': ('tid', 'chembl_id', 'target_type'),
    'compound_structures': ('molregno', 'standard_inchi_key'),
    'compound_properties': ('molregno', 'full_molformula'),
    'docs': ('doc_id', 'doc_type'),
}
PREFIX = {
    'activities': 'act', 'assays': 'assay', 'molecule_dictionary': 'mol',
    'target_dictionary': 'target', 'compound_structures': 'structure',
    'compound_properties': 'property', 'docs': 'doc',
}
HEADER = ('trial_id', 'width', 'size_pct', 'strategy', 'phase', 'round',
          'elapsed_s', 'output_rows', 'expected_rows', 'output_columns',
          'parquet_bytes', 'part_files', 'status', 'application_id', 'job_group',
          'output_path', 'error')


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def parse_args():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--input-root', default=DEFAULT_ROOT)
    p.add_argument('--output-root', required=True, help='Private directory for summary/event logs')
    p.add_argument('--width', choices=('narrow', 'wide'), required=True)
    p.add_argument('--size', type=int, choices=(10, 50, 100), required=True)
    p.add_argument('--strategies', choices=('both', 'default', 'broadcast', 'shuffle_hash'), default='both')
    p.add_argument('--warmups', type=int, default=1)
    p.add_argument('--repeats', type=int, default=5)
    p.add_argument('--dev-limit', type=int, default=0,
                   help='FOR VALIDATION ONLY: limit deterministic selected IDs to N; trial rows are not official')
    p.add_argument('--validation', action='store_true',
                   help='Run full-size validation with reduced repeats; NEVER counted as official')
    p.add_argument('--retain-output', action='store_true',
                   help='Retain measured Parquet outputs; full data may exhaust quota')
    p.add_argument('--expected-master', default='local[8]')
    p.add_argument('--expected-driver-memory', default='16g')
    args = p.parse_args()
    if args.warmups < 0 or args.repeats < 1 or args.dev_limit < 0:
        p.error('warmups >= 0, repeats >= 1, and dev-limit >= 0 are required')
    if not (args.dev_limit or args.validation) and (args.warmups != 1 or args.repeats != 5 or args.strategies != 'both'):
        p.error('Official trials require --warmups 1 --repeats 5 --strategies both. Use --validation for full-size validation or --dev-limit for tiny checks.')
    return args


def status_writer(path, rows):
    temp = path.with_suffix('.json.tmp')
    temp.write_text(json.dumps(rows, indent=2, default=str))
    os.replace(str(temp), str(path))


def count_output(spark, path):
    return spark.read.parquet(str(path)).count()


def main():
    args = parse_args()
    input_root = Path(args.input_root).expanduser().resolve()
    output_root = Path(args.output_root).expanduser().resolve()
    missing = [t for t in TABLES if not (input_root / t).is_dir()]
    if missing:
        raise RuntimeError('Missing/inaccessible Parquet input directories: ' + ', '.join(missing))
    output_root.mkdir(parents=True, exist_ok=True)
    if output_root == input_root or input_root in output_root.parents or output_root in input_root.parents:
        raise RuntimeError('Output root must be separate from the dataset input tree')

    stamp = datetime.now().strftime('%Y%m%d_%H%M%S_%f')
    label = 'DEV' if args.dev_limit else ('VALIDATION' if args.validation else 'OFFICIAL')
    run_dir = output_root / f'{label}_{args.width}_{args.size:03d}_{stamp}'
    run_dir.mkdir(exist_ok=False)
    events = run_dir / 'events'
    events.mkdir()
    parquet_root = run_dir / 'trial_output'
    parquet_root.mkdir()
    plan_root = run_dir / 'plans_before_write'
    plan_root.mkdir()
    csv_file = run_dir / 'trials.csv'
    summary_file = run_dir / 'run_summary.json'
    source_sha = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    config = {
        'spark.eventLog.enabled': 'true',
        'spark.eventLog.dir': events.as_uri(),
        'spark.sql.adaptive.enabled': 'true',
        'spark.sql.shuffle.partitions': '128',
        'spark.sql.autoBroadcastJoinThreshold': '10485760',
        'spark.sql.parquet.compression.codec': 'snappy',
        'spark.sql.parquet.mergeSchema': 'false',
        'spark.sql.adaptive.coalescePartitions.enabled': 'true',
    }
    builder = SparkSession.builder.appName(f'ChEMBL {label} {args.width} {args.size} percent')
    for k, v in config.items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel('WARN')
    report = {
        'status': 'STARTED', 'started_utc': utc_now(),
        'mode': label, 'is_official': label == 'OFFICIAL',
        'args': vars(args), 'input_root': str(input_root), 'run_dir': str(run_dir),
        'source_sha256': source_sha, 'hostname': os.uname().nodename,
        'spark_version': spark.version, 'spark_master': sc.master,
        'spark_app_id': sc.applicationId,
        'driver_memory_requested': args.expected_driver_memory,
        'effective_spark_conf': {k: spark.conf.get(k) for k in config if k.startswith('spark.sql.')},
        'spark_context_conf': dict(sc.getConf().getAll()),
        'sample_rule': 'pmod(xxhash64(activity_id), 100) < size_pct; nested deterministic samples',
        'query_scope': '7 tables; Parquet-write start to successful finish; output validation and deletion untimed',
        'event_dir': str(events), 'rows': [],
    }
    status_writer(summary_file, report)
    f = csv_file.open('w', newline='', buffering=1)
    writer = csv.DictWriter(f, fieldnames=HEADER)
    writer.writeheader()
    try:
        if spark.version != '3.3.1' or sc.master != args.expected_master:
            raise RuntimeError(f'Unexpected environment: Spark {spark.version}, master {sc.master}')
        mem = sc.getConf().get('spark.driver.memory', '<unset>')
        if mem.lower() != args.expected_driver_memory.lower():
            raise RuntimeError(f'Unexpected Spark driver memory {mem}; expected {args.expected_driver_memory}')
        if not spark.conf.get('spark.sql.adaptive.enabled').lower() == 'true':
            raise RuntimeError('AQE unexpectedly disabled')
        # Read full source metadata once. Only the activities relation is filtered.
        schemas = {t: spark.read.parquet(str(input_root / t)).schema for t in TABLES}
        expected_columns = 19 if args.width == 'narrow' else 127
        projected = {}
        for t in TABLES:
            names = list(NARROW[t]) if args.width == 'narrow' else schemas[t].fieldNames()
            missing_fields = sorted(set(names).difference(schemas[t].fieldNames()))
            if missing_fields:
                raise RuntimeError(f'Missing fields in {t}: {missing_fields}')
            projected[t] = names
        if sum(map(len, projected.values())) != expected_columns:
            raise RuntimeError(f'Expected {expected_columns} output fields; got {projected}')

        def table(t):
            # Preserve exact published join graph with the same projections for D and B.
            base = spark.read.parquet(str(input_root / t)).select(*projected[t])
            if t == 'activities':
                base = base.where(F.expr(f'pmod(xxhash64(activity_id), 100) < {args.size}'))
                if args.dev_limit:
                    # Developer-only deterministic cap; not representative of full 10% sample.
                    base = base.orderBy('activity_id').limit(args.dev_limit)
            return base.select(*[F.col(c).alias(f'{PREFIX[t]}_{c}') for c in projected[t]])

        def build(strategy):
            a = table('activities')
            assay, mol, target = table('assays'), table('molecule_dictionary'), table('target_dictionary')
            struct, prop, docs = table('compound_structures'), table('compound_properties'), table('docs')
            if strategy == 'broadcast':
                docs = F.broadcast(docs)
            elif strategy == 'shuffle_hash':
                docs = docs.hint('shuffle_hash')
            return (a.join(assay, F.col('act_assay_id') == F.col('assay_assay_id'), 'inner')
                    .join(mol, F.col('act_molregno') == F.col('mol_molregno'), 'inner')
                    .join(target, F.col('assay_tid') == F.col('target_tid'), 'inner')
                    .join(struct, F.col('act_molregno') == F.col('structure_molregno'), 'left')
                    .join(prop, F.col('act_molregno') == F.col('property_molregno'), 'left')
                    .join(docs, F.col('act_doc_id') == F.col('doc_doc_id'), 'left'))

        # Sample count is computed once OUTSIDE the timing window and checked against all writes.
        sample = table('activities')
        expected_rows = sample.count()
        if expected_rows == 0:
            raise RuntimeError('Selected activity sample is empty')
        report['expected_input_activity_rows'] = expected_rows
        report['projected_table_columns'] = projected
        status_writer(summary_file, report)
        print(f'{label} | {args.width.upper()} | {args.size}% | selected activities={expected_rows}', flush=True)

        strategies = ['default', 'broadcast', 'shuffle_hash'] if args.strategies == 'both' else [args.strategies]
        schedule = []
        for i in range(args.warmups):
            for strategy in (strategies if i % 2 == 0 else list(reversed(strategies))):
                schedule.append(('warmup', i + 1, strategy))
        for i in range(args.repeats):
            # Reverse pair order every round; balanced 3:2 order across five rounds.
            for strategy in (strategies if i % 2 == 0 else list(reversed(strategies))):
                schedule.append(('measured', i + 1, strategy))
        report['schedule'] = schedule
        status_writer(summary_file, report)
        all_ok = True
        for idx, (phase, round_num, strategy) in enumerate(schedule, 1):
            tid = f'{idx:02d}_{phase}_r{round_num}_{strategy}'
            dest = parquet_root / tid
            group = 'chembl_' + tid
            row = dict.fromkeys(HEADER, '')
            row.update(trial_id=tid, width=args.width, size_pct=args.size,
                       strategy=strategy, phase=phase, round=round_num,
                       expected_rows=expected_rows, output_columns=expected_columns,
                       application_id=sc.applicationId, job_group=group,
                       output_path=str(dest), status='STARTED')
            print(f'[{idx}/{len(schedule)}] {tid}: building query', flush=True)
            try:
                query = build(strategy)
                if len(query.columns) != expected_columns or len(set(query.columns)) != expected_columns:
                    raise RuntimeError(f'Unexpected/nonunique output columns: {len(query.columns)}')
                (plan_root / f'{tid}.txt').write_text(query._jdf.queryExecution().toString())
                sc.setJobGroup(group, tid, interruptOnCancel=True)
                # Critical timing boundary: only physical Parquet write action.
                start = time.perf_counter()
                query.write.mode('errorifexists').option('compression', 'snappy').parquet(str(dest))
                elapsed = time.perf_counter() - start
                row['elapsed_s'] = round(elapsed, 6)
                sc.setLocalProperty('spark.jobGroup.id', None)
                sc.setLocalProperty('spark.job.description', None)
                # All correctness checks and deletions BELOW are OUTSIDE time interval.
                saved = spark.read.parquet(str(dest))
                if saved.schema != query.schema:
                    raise RuntimeError('Output schema mismatch')
                actual_rows = count_output(spark, dest)
                row['output_rows'] = actual_rows
                if actual_rows != expected_rows:
                    raise RuntimeError(f'Output row count {actual_rows} != {expected_rows}')
                files = list(dest.glob('*.parquet'))
                row['part_files'] = len(files)
                row['parquet_bytes'] = sum(x.stat().st_size for x in files)
                if not files:
                    raise RuntimeError('No Parquet part files were produced')
                row['status'] = 'PASSED'
                if not args.retain_output:
                    shutil.rmtree(dest)  # Exactly this unique run-owned trial directory.
                print(f'PASS {tid}: {row["elapsed_s"]:.3f}s | {actual_rows} rows | {row["parquet_bytes"]} bytes', flush=True)
            except BaseException as exc:
                all_ok = False
                row['status'] = 'FAILED'
                row['error'] = repr(exc)
                print(f'FAILED {tid}: {exc}; retaining output if any', file=sys.stderr, flush=True)
                traceback.print_exc()
            finally:
                sc.setLocalProperty('spark.jobGroup.id', None)
                sc.setLocalProperty('spark.job.description', None)
                writer.writerow(row)
                f.flush()
                report['rows'].append(row)
                report['status'] = 'RUNNING' if all_ok else 'FAILED'
                status_writer(summary_file, report)
            if not all_ok:
                break
        report['status'] = 'PASSED' if all_ok else 'FAILED'
        if all_ok:
            report['finished_utc'] = utc_now()
            print('ALL REQUESTED TRIALS PASSED (see trials.csv and event logs)', flush=True)
        else:
            raise RuntimeError('Stopped on failed trial; see run_summary.json and preserved outputs')
    except BaseException as e:
        report['status'] = 'FAILED'
        report['fatal_error'] = repr(e)
        raise
    finally:
        status_writer(summary_file, report)
        f.close()
        spark.stop()
        print('Evidence directory:', run_dir, flush=True)
        print('Spark event log directory:', events, flush=True)
        print('Note: plan snapshots above are PRE-WRITE; inspect COMPLETED AQE SQL plans in event log.', flush=True)


if __name__ == '__main__':
    main()
