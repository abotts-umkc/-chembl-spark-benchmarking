from pathlib import Path
import json
import sqlite3
import time
import pyarrow as pa
import pyarrow.parquet as pq

project = Path.home() / "chembl_project"
db = project / "data/raw/chembl_37/chembl_37_sqlite/chembl_37.db"
root = project / "data/parquet"
root.mkdir(parents=True, exist_ok=True)

tables = {
    "activities": (
        24527044,
        [
            ("activity_id", pa.int64()),
            ("assay_id", pa.int64()),
            ("molregno", pa.int64()),
            ("standard_type", pa.string()),
        ],
    ),
    "assays": (
        1970438,
        [
            ("assay_id", pa.int64()),
            ("tid", pa.int64()),
            ("assay_type", pa.string()),
        ],
    ),
    "molecule_dictionary": (
        2921148,
        [
            ("molregno", pa.int64()),
            ("chembl_id", pa.string()),
        ],
    ),
    "target_dictionary": (
        18552,
        [
            ("tid", pa.int64()),
            ("chembl_id", pa.string()),
            ("pref_name", pa.string()),
            ("target_type", pa.string()),
        ],
    ),
}

with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
    for name, (expected, fields) in tables.items():
        output = root / name
        marker = output / "_SUCCESS.json"
        if marker.exists():
            print(f"{name}: already completed; skipping", flush=True)
            continue

        output.mkdir(exist_ok=True)
        if any(output.iterdir()):
            raise RuntimeError(
                f"{output} contains an incomplete export. "
                "Stop here and inspect it before restarting."
            )

        schema = pa.schema(fields)
        columns = ", ".join(schema.names)
        cursor = conn.execute(f"SELECT {columns} FROM {name}")
        total = 0
        nulls = {column: 0 for column in schema.names}
        started = time.perf_counter()

        print(f"\nStarting {name}: {expected:,} rows", flush=True)

        part = 0
        while True:
            rows = cursor.fetchmany(250000)
            if not rows:
                break

            arrays = [
                pa.array(values, type=field.type)
                for values, field in zip(zip(*rows), schema)
            ]
            table = pa.Table.from_arrays(arrays, schema=schema)
            path = output / f"part-{part:05d}.parquet"
            temporary = output / f"part-{part:05d}.tmp"

            pq.write_table(
                table,
                temporary,
                compression="snappy",
                version="1.0",
                use_dictionary=True,
            )
            saved = pq.read_table(temporary)
            if not saved.equals(table):
                raise RuntimeError(f"Readback mismatch: {temporary}")
            temporary.rename(path)

            for column in schema.names:
                nulls[column] += table[column].null_count
            total += table.num_rows
            part += 1
            print(f"  Verified {total:,} / {expected:,}", flush=True)
            del rows, arrays, table, saved

        if total != expected:
            raise RuntimeError(
                f"{name}: expected {expected:,}, exported {total:,}"
            )

        metadata_rows = sum(
            pq.ParquetFile(path).metadata.num_rows
            for path in output.glob("*.parquet")
        )
        if metadata_rows != total:
            raise RuntimeError(f"Parquet row-count mismatch: {name}")

        summary = {
            "release": 37,
            "table": name,
            "rows": total,
            "files": part,
            "null_counts": nulls,
            "schema": str(schema),
            "compression": "snappy",
            "pyarrow_version": pa.__version__,
            "elapsed_seconds": round(time.perf_counter() - started, 2),
        }
        marker.write_text(json.dumps(summary, indent=2))
        print(f"COMPLETE: {name}", flush=True)
        print(json.dumps(summary, indent=2), flush=True)

print("\nALL FOUR TABLES COMPLETE", flush=True)
