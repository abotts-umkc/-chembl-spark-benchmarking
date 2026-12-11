from pathlib import Path
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("ChEMBL data check").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

try:
    print("Spark:", spark.version, flush=True)
    print("Python:", sys.version.split()[0], flush=True)
    print("Master:", spark.sparkContext.master, flush=True)
    print("Parallelism:", spark.sparkContext.defaultParallelism, flush=True)

    root = Path.home() / "chembl_project/data/parquet"
    expected = {
        "activities": 24527044,
        "assays": 1970438,
        "molecule_dictionary": 2921148,
        "target_dictionary": 18552,
    }

    for name, target in expected.items():
        df = spark.read.parquet(str(root / name))
        df.printSchema()
        actual = df.count()
        assert actual == target, f"{name}: {actual} != {target}"

        # Read every selected column, not only Parquet row metadata.
        nulls = df.agg(*[
            F.sum(F.col(column).isNull().cast("long")).alias(column)
            for column in df.columns
        ]).first().asDict()
        assert all(value == 0 for value in nulls.values()), nulls

        print(f"PASS: {name}: {actual:,} rows; nulls={nulls}", flush=True)

    print("ALL SPARK READ CHECKS PASSED", flush=True)
finally:
    spark.stop()
