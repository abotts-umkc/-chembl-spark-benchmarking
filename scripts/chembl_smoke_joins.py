#!/usr/bin/env python3
"""ChEMBL seven-table join smoke tests. Not part of the timed benchmark matrix."""
from datetime import datetime
from pathlib import Path
import json
import shutil
import sys

from pyspark.sql import SparkSession, functions as F

ROOT = Path('/home/albdmc/chembl_project/data/parquet_benchmark_v1')
RESULTS = Path.home() / 'chembl_project' / 'results'
NARROW = {
    'activities': ['activity_id', 'assay_id', 'molregno', 'doc_id', 'standard_type'],
    'assays': ['assay_id', 'tid', 'assay_type'],
    'molecule_dictionary': ['molregno', 'chembl_id'],
    'target_dictionary': ['tid', 'chembl_id', 'target_type'],
    'compound_structures': ['molregno', 'standard_inchi_key'],
    'compound_properties': ['molregno', 'full_molformula'],
    'docs': ['doc_id', 'doc_type'],
}
PREFIX = {
    'activities': 'act', 'assays': 'assay', 'molecule_dictionary': 'mol',
    'target_dictionary': 'target', 'compound_structures': 'structure',
    'compound_properties': 'property', 'docs': 'doc',
}


def main():
    if not all((ROOT / t).is_dir() for t in NARROW):
        raise RuntimeError(f'Seven-table input not accessible: {ROOT}')
    RESULTS.mkdir(parents=True, exist_ok=True)
    run = RESULTS / ('benchmark_smoke_' + datetime.now().strftime('%Y%m%d_%H%M%S'))
    run.mkdir(exist_ok=False)
    event_dir = run / 'events'
    event_dir.mkdir()
    spark = (SparkSession.builder.appName('ChEMBL seven-table correctness smoke')
             .config('spark.eventLog.enabled', 'true')
             .config('spark.eventLog.dir', event_dir.as_uri())
             .config('spark.sql.adaptive.enabled', 'true')
             .config('spark.sql.shuffle.partitions', '128')
             .config('spark.sql.autoBroadcastJoinThreshold', '10485760')
             .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    report = {'status': 'STARTED', 'input_root': str(ROOT),
              'spark_version': spark.version, 'master': spark.sparkContext.master,
              'application_id': spark.sparkContext.applicationId,
              'description': 'Four correctness smoke cases, not measured trials',
              'cases': {}}
    outputs = []
    try:
        # Global sort and limit is intentional: a fixed development sample, not
        # the separate hash-based 10/50/100% benchmark sample.
        raw_activities = spark.read.parquet(str(ROOT / 'activities'))
        sample_ids = raw_activities.select('activity_id').orderBy('activity_id').limit(10000)
        sample_ids = sample_ids.cache()
        assert sample_ids.count() == 10000
        report['sample_rule'] = 'First 10,000 activity_id values ascending'
        report['sample_rows'] = 10000

        def get_table(table, width):
            cols = NARROW[table] if width == 'narrow' else spark.read.parquet(str(ROOT / table)).columns
            frame = spark.read.parquet(str(ROOT / table)).select(*cols)
            if table == 'activities':
                frame = frame.join(sample_ids, 'activity_id', 'inner')
            return frame.select(*[F.col(c).alias(PREFIX[table] + '_' + c) for c in frame.columns])

        def build(width, strategy):
            a = get_table('activities', width)
            assay = get_table('assays', width)
            mol = get_table('molecule_dictionary', width)
            target = get_table('target_dictionary', width)
            struct = get_table('compound_structures', width)
            prop = get_table('compound_properties', width)
            docs = get_table('docs', width)
            if strategy == 'broadcast':
                docs = F.broadcast(docs)
            joined = (a.join(assay, F.col('act_assay_id') == F.col('assay_assay_id'), 'inner')
                      .join(mol, F.col('act_molregno') == F.col('mol_molregno'), 'inner')
                      .join(target, F.col('assay_tid') == F.col('target_tid'), 'inner')
                      .join(struct, F.col('act_molregno') == F.col('structure_molregno'), 'left')
                      .join(prop, F.col('act_molregno') == F.col('property_molregno'), 'left')
                      .join(docs, F.col('act_doc_id') == F.col('doc_doc_id'), 'left'))
            return joined

        for width, ncols in [('narrow', 19), ('wide', 127)]:
            paths = {}
            for strategy in ['default', 'broadcast']:
                label = f'{width}_{strategy}'
                out = run / label
                joined = build(width, strategy)
                assert len(joined.columns) == ncols, (label, len(joined.columns))
                (run / f'{label}_plan_before_write.txt').write_text(
                    joined._jdf.queryExecution().toString())
                spark.sparkContext.setJobGroup(f'smoke_{label}', f'ChEMBL smoke: {label}')
                print(f'Writing {label} ...', flush=True)
                joined.write.mode('errorifexists').option('compression', 'snappy').parquet(str(out))
                paths[strategy] = out
                outputs.append(out)
                saved = spark.read.parquet(str(out))
                assert saved.schema == joined.schema, f'{label}: schema mismatch'
                assert saved.count() == 10000, f'{label}: expected 10000 rows'
                case = {'rows': 10000, 'columns': len(saved.columns),
                        'parquet_bytes': sum(p.stat().st_size for p in out.glob('*.parquet')),
                        'output_dir': str(out)}
                report['cases'][label] = case
                print(json.dumps({'case': label, **case}), flush=True)

            d = spark.read.parquet(str(paths['default']))
            b = spark.read.parquet(str(paths['broadcast']))
            assert d.schema == b.schema, f'{width}: strategy schemas differ'
            assert d.exceptAll(b).limit(1).count() == 0, f'{width}: default has unmatched rows'
            assert b.exceptAll(d).limit(1).count() == 0, f'{width}: broadcast has unmatched rows'
            print(f'{width.upper()} DEFAULT/BROADCAST CONTENT EQUALITY PASSED', flush=True)

        report['status'] = 'PASSED'
        print('ALL FOUR CORRECTNESS SMOKE CASES PASSED', flush=True)
        # Only remove generated Parquet after all assertions pass. Event logs and
        # compact evidence are always retained.
        for out in outputs:
            shutil.rmtree(out)
        report['temporary_parquet_removed'] = True
        sample_ids.unpersist()
    except Exception as exc:
        report['status'] = 'FAILED'
        report['error'] = repr(exc)
        print('SMOKE FAILED; preserving generated output for diagnosis', file=sys.stderr)
        raise
    finally:
        (run / 'smoke_summary.json').write_text(json.dumps(report, indent=2))
        spark.stop()
        print('Evidence directory:', run, flush=True)

if __name__ == '__main__':
    main()
