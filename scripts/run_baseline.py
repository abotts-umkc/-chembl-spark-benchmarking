from pathlib import Path
from datetime import datetime
import json
import time
from pyspark.sql import SparkSession, functions as F

project = Path.home() / "chembl_project"
output = project / "results" / datetime.now().strftime("baseline_%Y%m%d_%H%M%S")
output.mkdir(parents=True, exist_ok=False)

spark = SparkSession.builder.appName("ChEMBL query baseline").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

try:
    root = project / "data/parquet"
    activities = spark.read.parquet(str(root / "activities"))
    assays = spark.read.parquet(str(root / "assays"))
    molecules = spark.read.parquet(str(root / "molecule_dictionary"))
    targets = spark.read.parquet(str(root / "target_dictionary"))

    config = {
        "spark_version": spark.version,
        "master": spark.sparkContext.master,
        "parallelism": spark.sparkContext.defaultParallelism,
        "settings": {
            key: spark.conf.get(key)
            for key in [
                "spark.sql.shuffle.partitions",
                "spark.sql.adaptive.enabled",
                "spark.sql.autoBroadcastJoinThreshold",
            ]
        },
    }
    (output / "environment.json").write_text(json.dumps(config, indent=2))
    print(json.dumps(config, indent=2), flush=True)

    ic50 = activities.filter(F.col("standard_type") == "IC50")

    def q1():
        return (
            ic50.join(assays, "assay_id", "inner")
            .groupBy("assay_type")
            .agg(F.count("*").alias("activity_count"))
        )

    def q2():
        compounds = molecules.select(
            "molregno", F.col("chembl_id").alias("compound_chembl_id")
        )
        proteins = targets.filter(
            F.col("target_type") == "SINGLE PROTEIN"
        ).select(
            "tid",
            F.col("chembl_id").alias("target_chembl_id"),
            F.col("pref_name").alias("target_name"),
        )
        return (
            ic50.join(assays, "assay_id", "inner")
            .join(compounds, "molregno", "inner")
            .join(proteins, "tid", "inner")
            .groupBy("target_chembl_id", "target_name")
            .agg(
                F.countDistinct("compound_chembl_id")
                .alias("distinct_compound_count")
            )
        )

    summaries = []
    for name, build in [("Q1", q1), ("Q2", q2)]:
        started = time.perf_counter()
        result = build()
        rows = result.collect()
        elapsed = time.perf_counter() - started

        records = [row.asDict() for row in rows]
        records.sort(key=lambda record: json.dumps(record, sort_keys=True))

        if name == "Q1":
            total = sum(record["activity_count"] for record in records)
            assert total == 3623879, f"Q1 total mismatch: {total}"

        (output / f"{name}_results.json").write_text(
            json.dumps(records, indent=2)
        )
        (output / f"{name}_plan.txt").write_text(
            result._jdf.queryExecution().toString()
        )
        summaries.append({
            "query": name,
            "output_rows": len(records),
            "preliminary_seconds": round(elapsed, 3),
        })
        print(f"\n{name}: {len(records):,} output rows; {elapsed:.3f} seconds")
        print("Preview:", json.dumps(records[:5], indent=2), flush=True)

    (output / "summary.json").write_text(json.dumps(summaries, indent=2))
    print("\nBASELINE COMPLETE", flush=True)
    print("Results saved to:", output, flush=True)
finally:
    spark.stop()
