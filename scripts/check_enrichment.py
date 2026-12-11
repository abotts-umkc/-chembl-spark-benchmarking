from pathlib import Path
from datetime import datetime
import json

from pyspark.sql import SparkSession, functions as F

project = Path.home() / "chembl_project"
root = project / "data/parquet_benchmark_v1"
run = project / "results" / (
    "enrichment_check_" + datetime.now().strftime("%Y%m%d_%H%M%S")
)
run.mkdir(parents=True, exist_ok=False)

spark = SparkSession.builder.appName(
    "ChEMBL enrichment correctness pilot"
).getOrCreate()
spark.sparkContext.setLogLevel("WARN")

def prefixed(table, prefix):
    df = spark.read.parquet(str(root / table))
    return df.select(*[
        F.col(column).alias(f"{prefix}_{column}")
        for column in df.columns
    ])

try:
    # A deterministic development sample; not a benchmark size sample.
    activities = (
        prefixed("activities", "act")
        .orderBy("act_activity_id")
        .limit(10000)
        .cache()
    )

    expected = activities.count()
    assert expected == 10000

    assays = prefixed("assays", "assay")
    molecules = prefixed("molecule_dictionary", "mol")
    targets = prefixed("target_dictionary", "target")
    structures = prefixed("compound_structures", "structure")
    properties = prefixed("compound_properties", "property")
    docs = prefixed("docs", "doc")

    joined = (
        activities
        .join(
            assays,
            activities.act_assay_id == assays.assay_assay_id,
            "inner",
        )
        .join(
            molecules,
            F.col("act_molregno") == molecules.mol_molregno,
            "inner",
        )
        .join(
            targets,
            F.col("assay_tid") == targets.target_tid,
            "inner",
        )
        .join(
            structures,
            F.col("act_molregno") == structures.structure_molregno,
            "left",
        )
        .join(
            properties,
            F.col("act_molregno") == properties.property_molregno,
            "left",
        )
        .join(
            docs,
            F.col("act_doc_id") == docs.doc_doc_id,
            "left",
        )
    )

    # Writing all columns forces materialization of the full payload.
    output = run / "enriched_sample"
    joined.write.mode("errorifexists").option(
        "compression", "snappy"
    ).parquet(str(output))

    saved = spark.read.parquet(str(output))
    actual = saved.count()
    assert actual == expected, (actual, expected)
    assert len(saved.columns) == len(set(saved.columns))

    expected_ids = activities.select("act_activity_id")
    actual_ids = saved.select("act_activity_id")

    assert expected_ids.exceptAll(actual_ids).limit(1).count() == 0
    assert actual_ids.exceptAll(expected_ids).limit(1).count() == 0

    # Compare all output fields after readback, including nulls.
    assert joined.exceptAll(saved).limit(1).count() == 0
    assert saved.exceptAll(joined).limit(1).count() == 0

    coverage = saved.agg(
        F.sum(
            F.col("structure_molregno").isNull().cast("long")
        ).alias("without_structure"),
        F.sum(
            F.col("property_molregno").isNull().cast("long")
        ).alias("without_properties"),
        F.sum(
            F.col("doc_doc_id").isNull().cast("long")
        ).alias("without_document"),
    ).first().asDict()

    report = {
        "sample_rule": "first 10000 activities ordered by activity_id",
        "input_rows": expected,
        "output_rows": actual,
        "output_columns": len(saved.columns),
        "activity_id_multiplicities_match": True,
        "full_output_readback_matches": True,
        "missing_annotations": coverage,
        "parquet_bytes": sum(
            p.stat().st_size for p in output.glob("*.parquet")
        ),
        "master": spark.sparkContext.master,
    }

    (run / "summary.json").write_text(json.dumps(report, indent=2))
    (run / "query_plan.txt").write_text(
        joined._jdf.queryExecution().toString()
    )

    print(json.dumps(report, indent=2), flush=True)
    print("ENRICHMENT SAMPLE CHECK PASSED", flush=True)
    print("Saved:", run, flush=True)

finally:
    spark.stop()
