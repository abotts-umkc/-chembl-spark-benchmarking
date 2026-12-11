from pathlib import Path
import json
from pyspark.sql import SparkSession, functions as F

project = Path.home() / "chembl_project"
source = project / "data/parquet_expanded_v1"
destination = project / "data/parquet_benchmark_v1"

# Initial layout: more files for the large structure payload.
layout = {
    "activities": 32,
    "assays": 8,
    "molecule_dictionary": 8,
    "target_dictionary": 1,
    "compound_structures": 64,
    "compound_properties": 8,
    "docs": 4,
}

spark = SparkSession.builder.appName(
    "ChEMBL benchmark input preparation"
).getOrCreate()
spark.sparkContext.setLogLevel("WARN")

try:
    for name, partitions in layout.items():
        output = destination / name

        # Refuse to replace existing outputs.
        if output.exists():
            raise RuntimeError(f"Output already exists: {output}")

        original = spark.read.parquet(str(source / name))
        manifest = json.loads(
            (source / name / "_SUCCESS.json").read_text()
        )

        print(f"Preparing {name}...", flush=True)

        (
            original.repartition(partitions)
            .write.mode("errorifexists")
            .option("compression", "snappy")
            .parquet(str(output))
        )

        saved = spark.read.parquet(str(output))

        assert saved.schema == original.schema, name

        stats = saved.agg(
            F.count("*").alias("__rows"),
            *[
                F.sum(F.col(c).isNull().cast("long")).alias(c)
                for c in saved.columns
            ],
        ).first().asDict()

        rows = stats.pop("__rows")
        assert rows == manifest["rows"], name
        assert stats == manifest["null_counts"], name

        files = list(output.glob("*.parquet"))
        report = {
            "table": name,
            "rows": rows,
            "requested_partitions": partitions,
            "files": len(files),
            "parquet_bytes": sum(p.stat().st_size for p in files),
            "null_counts": stats,
            "source": str(source / name),
        }
        (output / "_PREPARATION.json").write_text(
            json.dumps(report, indent=2)
        )

        print(
            f"PASS {name}: {rows:,} rows; "
            f"{len(files)} files; "
            f"{report['parquet_bytes'] / 1024**3:.3f} GiB",
            flush=True,
        )

    print("\nBENCHMARK INPUT PREPARATION COMPLETE", flush=True)
finally:
    spark.stop()
