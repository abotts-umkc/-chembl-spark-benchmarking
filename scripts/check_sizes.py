from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("ChEMBL size estimates").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

try:
    root = Path.home() / "chembl_project/data/parquet"
    for name in ["assays", "molecule_dictionary", "target_dictionary"]:
        df = spark.read.parquet(str(root / name))
        if name == "target_dictionary":
            df = df.filter(F.col("target_type") == "SINGLE PROTEIN")
        estimate = df._jdf.queryExecution().optimizedPlan().stats().sizeInBytes()
        print(f"{name}: optimizer estimate = {estimate} bytes", flush=True)
finally:
    spark.stop()
