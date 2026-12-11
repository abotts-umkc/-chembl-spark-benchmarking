from pathlib import Path
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("ChEMBL join key checks").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

try:
    root = Path.home() / "chembl_project/data/parquet"
    tables = {
        name: spark.read.parquet(str(root / name))
        for name in [
            "activities", "assays",
            "molecule_dictionary", "target_dictionary"
        ]
    }

    for name, key in [
        ("assays", "assay_id"),
        ("molecule_dictionary", "molregno"),
        ("target_dictionary", "tid"),
    ]:
        duplicates = (
            tables[name].groupBy(key).count()
            .filter("count > 1").count()
        )
        print(f"{name}: duplicate {key} groups = {duplicates}", flush=True)
        assert duplicates == 0, f"Duplicate keys in {name}"

    for left, right, key in [
        ("activities", "assays", "assay_id"),
        ("activities", "molecule_dictionary", "molregno"),
        ("assays", "target_dictionary", "tid"),
    ]:
        unmatched = tables[left].join(
            tables[right].select(key), key, "left_anti"
        ).count()
        print(
            f"{left} -> {right}: unmatched rows = {unmatched}",
            flush=True,
        )

    print("JOIN KEY CHECKS COMPLETE", flush=True)
finally:
    spark.stop()
