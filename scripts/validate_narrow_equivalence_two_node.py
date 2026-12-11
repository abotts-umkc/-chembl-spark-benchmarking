#!/usr/bin/env python3
"""Independent W10 multiset-equivalence check. Does not modify benchmark scripts or outputs.

Compares 256-bit SHA-2 fingerprints of the complete 19-column rows, retaining
multiplicity of duplicate records. SHA-256 collision risk is negligible, but this
is a probabilistic fingerprint comparison, not byte-for-byte proof.
"""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

TABLES = (
    'activities', 'assays', 'molecule_dictionary', 'target_dictionary',
    'compound_structures', 'compound_properties', 'docs',
)
PREFIX = {
    'activities': 'act', 'assays': 'assay',
    'molecule_dictionary': 'mol', 'target_dictionary': 'target',
    'compound_structures': 'structure', 'compound_properties': 'property',
    'docs': 'doc',
}



NARROW = {
    'activities': ('activity_id', 'assay_id', 'molregno', 'doc_id', 'standard_type'),
    'assays': ('assay_id', 'tid', 'assay_type'),
    'molecule_dictionary': ('molregno', 'chembl_id'),
    'target_dictionary': ('tid', 'chembl_id', 'target_type'),
    'compound_structures': ('molregno', 'standard_inchi_key'),
    'compound_properties': ('molregno', 'full_molformula'),
    'docs': ('doc_id', 'doc_type'),
}

def main():
    p = argparse.ArgumentParser(description='Check identical full-row multisets for the W10 join strategies')
    p.add_argument('--input-root', default='/home/albdmc/chembl_project/data/parquet_benchmark_v1')
    p.add_argument('--size', type=int, default=10)
    p.add_argument('--output-json', default='')
    args = p.parse_args()
    if args.size not in (10, 50, 100):
        p.error('size must be 10, 50 or 100')
    root = Path(args.input_root).expanduser().resolve()
    missing = [t for t in TABLES if not (root/t).is_dir()]
    if missing:
        raise RuntimeError('Missing input tables: ' + ', '.join(missing))

    spark = (SparkSession.builder
        .appName(f'ChEMBL INDEPENDENT equivalence N{args.size}')
        .config('spark.sql.adaptive.enabled', 'true')
        .config('spark.sql.shuffle.partitions', '128')
        .config('spark.sql.autoBroadcastJoinThreshold', '10485760')
        .config('spark.sql.adaptive.coalescePartitions.enabled', 'true')
        .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    if spark.version != '3.3.1' or spark.sparkContext.master != 'spark://c136.mgmt.hellbender:7077':
        raise RuntimeError('Environment mismatch. Expected Spark 3.3.1 with two-node standalone master')
    schemas = {t: spark.read.parquet(str(root/t)).schema for t in TABLES}
    all_columns = [f'{PREFIX[t]}_{c}' for t in TABLES for c in NARROW[t]]
    if len(all_columns) != 19 or len(set(all_columns)) != 19:
        raise RuntimeError(f'Unexpected narrow schema: {len(all_columns)} fields')

    def table(t):
        base = spark.read.parquet(str(root/t)).select(*NARROW[t])
        if t == 'activities':
            base = base.where(F.expr(f'pmod(xxhash64(activity_id), 100) < {args.size}'))
        return base.select(*[F.col(c).alias(f'{PREFIX[t]}_{c}') for c in NARROW[t]])

    def build(strategy):
        a = table('activities')
        assay, mol, target = table('assays'), table('molecule_dictionary'), table('target_dictionary')
        struct, prop, docs = table('compound_structures'), table('compound_properties'), table('docs')
        if strategy == 'broadcast':
            docs = F.broadcast(docs)
        return (a.join(assay, F.col('act_assay_id') == F.col('assay_assay_id'), 'inner')
            .join(mol, F.col('act_molregno') == F.col('mol_molregno'), 'inner')
            .join(target, F.col('assay_tid') == F.col('target_tid'), 'inner')
            .join(struct, F.col('act_molregno') == F.col('structure_molregno'), 'left')
            .join(prop, F.col('act_molregno') == F.col('property_molregno'), 'left')
            .join(docs, F.col('act_doc_id') == F.col('doc_doc_id'), 'left'))

    default = build('default')
    broadcast = build('broadcast')
    if default.schema != broadcast.schema or default.columns != all_columns:
        raise RuntimeError('Output schemas/order differ')
    # Serialize every column in stable schema order, preserving null keys.
    # Compute full-row SHA-256 hashes; a signed multiset delta detects missing,
    # extra, or different rows AND different duplicate multiplicities.
    def signed(df, sign):
        json_row = F.to_json(F.struct(*[F.col(c) for c in all_columns]),
                             options={'ignoreNullFields': 'false'})
        return df.select(F.sha2(json_row, 256).alias('row_sha256'),
                         F.lit(sign).cast('long').alias('delta'))

    print('Checking all 19 columns; comparing multiset of SHA-256 row fingerprints.', flush=True)
    print('No outputs from the official run are needed or changed.', flush=True)
    signed_rows = signed(default, +1).unionByName(signed(broadcast, -1))
    differences = (signed_rows.groupBy('row_sha256')
                   .agg(F.sum('delta').alias('net_count'))
                   .where(F.col('net_count') != 0))
    mismatch_sample = differences.limit(5).collect()
    status = 'PASS' if not mismatch_sample else 'FAIL'
    result = {
        'status': status, 'size_pct': args.size, 'width': 'narrow',
        'columns_compared': len(all_columns),
        'method': 'Full 19-column JSON row serialization with nulls + SHA-256; signed multiset grouping preserving duplicates',
        'caveat': 'Cryptographic row fingerprint comparison; SHA-256 collisions are theoretically possible',
        'input_root': str(root), 'spark_version': spark.version,
        'spark_master': spark.sparkContext.master,
        'checked_utc': datetime.now(timezone.utc).isoformat(),
        'mismatch_examples': [{'row_sha256': r['row_sha256'], 'net_count': r['net_count']}
                              for r in mismatch_sample],
    }
    print(json.dumps(result, indent=2), flush=True)
    if args.output_json:
        path = Path(args.output_json).expanduser()
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(result, indent=2) + '\n')
        print(f'Saved: {path}', flush=True)
    spark.stop()
    if status != 'PASS':
        raise SystemExit(1)


if __name__ == '__main__':
    main()
