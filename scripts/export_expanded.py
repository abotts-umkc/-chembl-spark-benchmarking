from pathlib import Path
import json
import sqlite3
import time

import pyarrow as pa
import pyarrow.parquet as pq

project = Path.home() / "chembl_project"
db = project / "data/raw/chembl_37/chembl_37_sqlite/chembl_37.db"
root = project / "data/parquet_expanded_v1"

tables = [
    "activities",
    "assays",
    "molecule_dictionary",
    "target_dictionary",
    "compound_structures",
    "compound_properties",
    "docs",
]

def quote(name):
    return '"' + name.replace('"', '""') + '"'

root.mkdir(parents=True, exist_ok=True)

with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as con:
    con.execute("PRAGMA query_only = ON")

    for name in tables:
        folder = root / name
        success = folder / "_SUCCESS.json"

        if success.exists():
            print(f"Already complete: {name}", flush=True)
            continue

        # Do not overwrite a partially completed export.
        if folder.exists() and any(folder.iterdir()):
            raise RuntimeError(
                f"Partial export exists: {folder}. "
                "Inspect it before restarting this table."
            )

        folder.mkdir(exist_ok=True)
        started = time.perf_counter()

        columns = list(
            con.execute(f"PRAGMA table_info({quote(name)})")
        )
        fields = []
        conversions = {}

        for column in columns:
            column_name, declared = column[1], column[2]
            is_integer = "INT" in declared.upper()
            arrow_type = pa.int64() if is_integer else pa.string()
            fields.append(pa.field(column_name, arrow_type))
            conversions[column_name] = {
                "sqlite_declared_type": declared,
                "parquet_type": str(arrow_type),
            }

        schema = pa.schema(fields)
        expected = con.execute(
            f"SELECT COUNT(*) FROM {quote(name)}"
        ).fetchone()[0]

        cursor = con.execute(
            f"SELECT {', '.join(quote(f.name) for f in schema)} "
            f"FROM {quote(name)}"
        )

        total = 0
        files = 0
        nulls = {field.name: 0 for field in schema}

        print(f"\nStarting {name}: {expected:,} rows", flush=True)

        while True:
            rows = cursor.fetchmany(10000)
            if not rows:
                break

            arrays = []
            for index, field in enumerate(schema):
                values = [row[index] for row in rows]

                if pa.types.is_string(field.type):
                    values = [
                        None if value is None else str(value)
                        for value in values
                    ]

                array = pa.array(values, type=field.type)
                nulls[field.name] += array.null_count
                arrays.append(array)

            table = pa.Table.from_arrays(arrays, schema=schema)
            path = folder / f"part-{files:05d}.parquet"

            pq.write_table(
                table,
                path,
                compression="snappy",
                version="1.0",
                use_dictionary=True,
            )

            saved = pq.read_table(path)
            if not saved.equals(table):
                raise RuntimeError(f"Readback mismatch: {path}")

            total += table.num_rows
            files += 1

            if files % 25 == 0 or total == expected:
                print(
                    f"  Verified {total:,} / {expected:,}",
                    flush=True,
                )

        if total != expected:
            raise RuntimeError(f"{name}: {total} != {expected}")

        report = {
            "release": 37,
            "table": name,
            "rows": total,
            "files": files,
            "null_counts": nulls,
            "column_types": conversions,
            "parquet_bytes": sum(
                path.stat().st_size
                for path in folder.glob("*.parquet")
            ),
            "compression": "snappy",
            "pyarrow_version": pa.__version__,
            "elapsed_seconds": round(
                time.perf_counter() - started, 2
            ),
        }

        success.write_text(json.dumps(report, indent=2))
        print(
            f"COMPLETE: {name}; "
            f"{report['parquet_bytes'] / 1024**3:.3f} GiB",
            flush=True,
        )

print("\nALL EXPANDED EXPORTS COMPLETE", flush=True)
