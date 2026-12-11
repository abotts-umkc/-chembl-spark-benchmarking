from pathlib import Path
from datetime import datetime
import json
import time
from pyspark.sql import SparkSession, functions as F

project = Path.home() / "chembl_project"
output = project / "results" / datetime.now().strftime("broadcast_%Y%m%d_%H%M%S")
output.mkdir(parents=True, exist_ok=False)
events = output / "events"
events.mkdir()

spark = (
    SparkSession.builder.appName("ChEMBL compound broadcast pilot")
    .config("spark.eventLog.enabled", "true")
    .config("spark.eventLog.dir", events.as_uri())
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

try:
    root = project / "data/parquet"
    activities = spark.read.parquet(str(root / "activities"))
    assays = spark.read.parquet(str(root / "assays"))
    compounds = spark.read.parquet(
        str(root / "molecule_dictionary")
    ).select(
        "molregno",
        F.col("chembl_id").alias("compound_chembl_id"),
    )
    proteins = spark.read.parquet(
        str(root / "target_dictionary")
    ).filter(
        F.col("target_type") == "SINGLE PROTEIN"
    ).select(
        "tid",
        F.col("chembl_id").alias("target_chembl_id"),
        F.col("pref_name").alias("target_name"),
    )

    settings = {
        key: spark.conf.get(key)
        for key in [
            "spark.sql.shuffle.partitions",
            "spark.sql.adaptive.enabled",
            "spark.sql.autoBroadcastJoinThreshold",
        ]
    }
    print("Settings:", json.dumps(settings), flush=True)

    started = time.perf_counter()
    result = (
        activities.filter(F.col("standard_type") == "IC50")
        .join(assays, "assay_id")
        .join(F.broadcast(compounds), "molregno")
        .join(proteins, "tid")
        .groupBy("target_chembl_id", "target_name")
        .agg(
            F.countDistinct("compound_chembl_id")
            .alias("distinct_compound_count")
        )
    )
    records = [row.asDict() for row in result.collect()]
    elapsed = time.perf_counter() - started

    baseline = json.loads(
        (project / "results/baseline_20261025_003339/Q2_results.json")
        .read_text()
    )
    def canonical(rows):
        return sorted(json.dumps(row, sort_keys=True) for row in rows)

    matches = canonical(records) == canonical(baseline)
    plan = result._jdf.queryExecution().toString()
    (output / "Q2_plan.txt").write_text(plan)
    (output / "Q2_results.json").write_text(json.dumps(records, indent=2))

    summary = {
        "query": "Q2",
        "variant": "explicit compound broadcast",
        "output_rows": len(records),
        "matches_baseline": matches,
        "preliminary_seconds": round(elapsed, 3),
        "settings": settings,
    }
    (output / "summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary, indent=2), flush=True)
    print("Saved to:", output, flush=True)
    assert matches, "Results differ from baseline"
finally:
    spark.stop()
