from pyspark.sql import SparkSession

root = "/home/albdmc/chembl_project/data/parquet_benchmark_v1"

spark = (
    SparkSession.builder
    .appName("ChEMBL benchmark schema inspection")
    .getOrCreate()
)

tables = [
    "activities",
    "assays",
    "molecule_dictionary",
    "target_dictionary",
    "compound_structures",
    "compound_properties",
    "docs",
]

try:
    for table in tables:
        df = spark.read.parquet(f"{root}/{table}")
        print(f"\n=== {table.upper()} ===", flush=True)
        print(", ".join(df.columns), flush=True)
finally:
    spark.stop()
