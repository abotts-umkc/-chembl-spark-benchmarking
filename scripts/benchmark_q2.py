from pathlib import Path
from datetime import datetime
import csv
import json
import statistics
import time
from pyspark.sql import SparkSession, functions as F

project = Path.home() / "chembl_project"
output = project / "results" / datetime.now().strftime("q2_compare_%Y%m%d_%H%M%S")
output.mkdir(parents=True, exist_ok=False)
events = output / "events"
events.mkdir()

spark = (
    SparkSession.builder.appName("ChEMBL Q2 strategy comparison")
    .config("spark.eventLog.enabled", "true")
    .config("spark.eventLog.dir", events.as_uri())
    .config("spark.sql.shuffle.partitions", "200")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.autoBroadcastJoinThreshold", "10485760")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

def canonical(records):
    return sorted(json.dumps(row, sort_keys=True) for row in records)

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

    expected = canonical(json.loads(
        (project / "results/baseline_20261025_003339/Q2_results.json")
        .read_text()
    ))

    environment = {
        "spark": spark.version,
        "master": spark.sparkContext.master,
        "parallelism": spark.sparkContext.defaultParallelism,
        "spark_conf": dict(spark.sparkContext.getConf().getAll()),
        "sql_settings": {
            key: spark.conf.get(key)
            for key in [
                "spark.sql.shuffle.partitions",
                "spark.sql.adaptive.enabled",
                "spark.sql.autoBroadcastJoinThreshold",
            ]
        },
        "input": str(root),
        "explicit_caching": False,
    }
    (output / "environment.json").write_text(
        json.dumps(environment, indent=2)
    )

    def build(variant):
        dimension = (
            F.broadcast(compounds)
            if variant == "broadcast"
            else compounds
        )
        return (
            activities.filter(F.col("standard_type") == "IC50")
            .join(assays, "assay_id")
            .join(dimension, "molregno")
            .join(proteins, "tid")
            .groupBy("target_chembl_id", "target_name")
            .agg(
                F.countDistinct("compound_chembl_id")
                .alias("distinct_compound_count")
            )
        )

    fields = [
        "variant", "round", "warmup", "seconds",
        "output_rows", "matches_baseline"
    ]
    timings = {"default": [], "broadcast": []}

    with (output / "runs.csv").open("w", newline="") as log:
        writer = csv.DictWriter(log, fieldnames=fields)
        writer.writeheader()

        # Round 0 is an untimed-for-analysis warm-up for each variant.
        for round_number in range(6):
            order = (
                ["default", "broadcast"]
                if round_number % 2 == 0
                else ["broadcast", "default"]
            )
            for variant in order:
                label = f"{variant}_round_{round_number}"
                spark.sparkContext.setJobGroup(label, label)

                started = time.perf_counter()
                result = build(variant)
                records = [row.asDict() for row in result.collect()]
                seconds = time.perf_counter() - started

                matches = canonical(records) == expected
                record = {
                    "variant": variant,
                    "round": round_number,
                    "warmup": round_number == 0,
                    "seconds": seconds,
                    "output_rows": len(records),
                    "matches_baseline": matches,
                }
                writer.writerow(record)
                log.flush()

                (output / f"{label}_plan.txt").write_text(
                    result._jdf.queryExecution().toString()
                )
                print(json.dumps(record), flush=True)
                assert matches, f"Result mismatch: {label}"

                if round_number > 0:
                    timings[variant].append(seconds)

    summary = {
        variant: {
            "runs": len(values),
            "median_seconds": statistics.median(values),
            "min_seconds": min(values),
            "max_seconds": max(values),
        }
        for variant, values in timings.items()
    }
    summary["default_over_broadcast_ratio"] = (
        summary["default"]["median_seconds"]
        / summary["broadcast"]["median_seconds"]
    )
    (output / "summary.json").write_text(json.dumps(summary, indent=2))
    print("\nBENCHMARK COMPLETE", flush=True)
    print(json.dumps(summary, indent=2), flush=True)
    print("Saved to:", output, flush=True)
finally:
    spark.stop()
