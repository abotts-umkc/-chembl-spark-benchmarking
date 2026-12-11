from pathlib import Path
import json

from pyspark.sql import SparkSession, functions as F

project = Path.home() / "chembl_project"
root = project / "data/parquet_expanded_v1"

names = [
    "activities", "assays", "molecule_dictionary",
    "target_dictionary", "compound_structures",
    "compound_properties", "docs",
]

spark = SparkSession.builder.appName(
    "ChEMBL expanded validation"
).getOrCreate()
spark.sparkContext.setLogLevel("WARN")

report = {"tables": {}, "unmatched_activity_rows": {}}

try:
    for name in names:
        manifest = json.loads(
            (root / name / "_SUCCESS.json").read_text()
        )
        df = spark.read.parquet(str(root / name))

        # Aggregating all columns forces Spark to read their values.
        stats = df.agg(
            F.count("*").alias("__rows"),
            *[
                F.sum(
                    F.col(column).isNull().cast("long")
                ).alias(column)
                for column in df.columns
            ],
        ).first().asDict()

        count = stats.pop("__rows")
        assert count == manifest["rows"], (name, count)
        assert stats == manifest["null_counts"], (
            name, "Null counts differ from export"
        )

        report["tables"][name] = {
            "rows": count,
            "columns": len(df.columns),
            "null_counts": stats,
        }
        print(
            f"PASS {name}: {count:,} rows; "
            f"{len(df.columns)} columns; null counts match",
            flush=True,
        )

    keys = {
        "assays": "assay_id",
        "molecule_dictionary": "molregno",
        "target_dictionary": "tid",
        "compound_structures": "molregno",
        "compound_properties": "molregno",
        "docs": "doc_id",
    }

    dimensions = {}

    for name, key in keys.items():
        df = spark.read.parquet(str(root / name)).select(key)
        duplicate_groups = (
            df.groupBy(key).count()
            .filter(F.col("count") > 1).count()
        )
        assert duplicate_groups == 0, (name, duplicate_groups)
        assert df.filter(F.col(key).isNull()).count() == 0, name
        dimensions[name] = df

        print(f"PASS unique non-null key: {name}.{key}", flush=True)

    activities = spark.read.parquet(
        str(root / "activities")
    ).select("activity_id", "assay_id", "molregno", "doc_id")

    for name, key in keys.items():
        if name == "target_dictionary":
            continue

        missing = activities.join(
            dimensions[name], key, "left_anti"
        ).count()

        report["unmatched_activity_rows"][name] = missing
        print(
            f"Activities without {name}: {missing:,}",
            flush=True,
        )

        if name in ("assays", "molecule_dictionary"):
            assert missing == 0, name

    assays = spark.read.parquet(
        str(root / "assays")
    ).select("assay_id", "tid")

    unmatched_targets = assays.join(
        dimensions["target_dictionary"], "tid", "left_anti"
    ).count()
    assert unmatched_targets == 0, unmatched_targets

    report["unmatched_assay_target_rows"] = unmatched_targets

    output = project / "results/inventory/expanded_spark_checks.json"
    output.write_text(json.dumps(report, indent=2))

    print("\nALL EXPANDED SPARK CHECKS PASSED", flush=True)
    print("Saved:", output, flush=True)
finally:
    spark.stop()
