from pathlib import Path
from datetime import datetime
import json
import time

from pyspark.sql import SparkSession, functions as F

project = Path.home() / "chembl_project"
root = project / "data/parquet_benchmark_v1"
run = project / "results" / (
    "enrichment_docs_broadcast_" + datetime.now().strftime("%Y%m%d_%H%M%S")
)
run.mkdir(parents=True, exist_ok=False)
events = run / "events"
events.mkdir()

spark = (
    SparkSession.builder
    .appName("ChEMBL document broadcast pilot")
    .config("spark.eventLog.enabled", "true")
    .config("spark.eventLog.dir", events.as_uri())
    .config("spark.sql.shuffle.partitions", "128")
    .config("spark.sql.debug.maxToStringFields", "300")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

def read(table, prefix):
    df = spark.read.parquet(str(root / table))
    return df.select(*[
        F.col(c).alias(f"{prefix}_{c}") for c in df.columns
    ])

try:
    environment = {
        "spark_version": spark.version,
        "master": spark.sparkContext.master,
        "application_id": spark.sparkContext.applicationId,
        "slurm_job_id": __import__("os").environ.get("SLURM_JOB_ID"),
        "settings": {
            key: spark.conf.get(key)
            for key in [
                "spark.sql.shuffle.partitions",
                "spark.sql.adaptive.enabled",
                "spark.sql.autoBroadcastJoinThreshold",
            ]
        },
    }
    (run / "environment.json").write_text(
        json.dumps(environment, indent=2)
    )

    started = time.perf_counter()

    act = read("activities", "act")
    assay = read("assays", "assay")
    mol = read("molecule_dictionary", "mol")
    target = read("target_dictionary", "target")
    structure = read("compound_structures", "structure")
    prop = read("compound_properties", "property")
    doc = F.broadcast(read("docs", "doc"))

    joined = (
        act
        .join(assay,
              F.col("act_assay_id") == F.col("assay_assay_id"),
              "inner")
        .join(mol,
              F.col("act_molregno") == F.col("mol_molregno"),
              "inner")
        .join(target,
              F.col("assay_tid") == F.col("target_tid"),
              "inner")
        .join(structure,
              F.col("act_molregno") == F.col("structure_molregno"),
              "left")
        .join(prop,
              F.col("act_molregno") == F.col("property_molregno"),
              "left")
        .join(doc,
              F.col("act_doc_id") == F.col("doc_doc_id"),
              "left")
    )

    output = run / "enriched"
    print("Writing full enrichment:", output, flush=True)

    spark.sparkContext.setJobGroup(
        "docs_broadcast_write",
        "Seven-table join with document broadcast and Parquet write"
    )
    (
        joined.write.mode("errorifexists")
        .option("compression", "snappy")
        .parquet(str(output))
    )
    elapsed = time.perf_counter() - started
    spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
    spark.sparkContext.setLocalProperty("spark.job.description", None)

    print(f"Write completed in {elapsed:.2f} seconds", flush=True)
    print("Validating saved output...", flush=True)

    saved = spark.read.parquet(str(output))
    assert saved.schema == joined.schema, "Schema mismatch"
    assert len(saved.columns) == 127, len(saved.columns)

    stats = saved.agg(
        F.count("*").alias("output_rows"),
        F.sum(F.col("structure_molregno").isNull().cast("long"))
            .alias("without_structure"),
        F.sum(F.col("property_molregno").isNull().cast("long"))
            .alias("without_properties"),
        F.sum(F.col("doc_doc_id").isNull().cast("long"))
            .alias("without_document"),
    ).first().asDict()

    assert stats["output_rows"] == 24527044, stats
    assert stats["without_structure"] == 226535, stats
    assert stats["without_properties"] == 147405, stats
    assert stats["without_document"] == 0, stats

    # Compare activity-ID multisets, including repeated IDs.
    original_ids = act.select("act_activity_id")
    saved_ids = saved.select("act_activity_id")
    assert original_ids.exceptAll(saved_ids).limit(1).count() == 0
    assert saved_ids.exceptAll(original_ids).limit(1).count() == 0

    files = list(output.glob("*.parquet"))
    report = {
        **stats,
        "output_columns": len(saved.columns),
        "activity_id_multiplicities_match": True,
        "query_and_write_seconds": elapsed,
        "output_files": len(files),
        "output_parquet_bytes": sum(p.stat().st_size for p in files),
        "validation_included_in_timing": False,
        "note": "Single document-broadcast pilot; not a repeated benchmark",
    }

    (run / "summary.json").write_text(json.dumps(report, indent=2))
    (run / "query_plan.txt").write_text(
        joined._jdf.queryExecution().toString()
    )

    print(json.dumps(report, indent=2), flush=True)
    print("FULL ENRICHMENT CHECKS PASSED", flush=True)
    print("Saved:", run, flush=True)
finally:
    spark.stop()
