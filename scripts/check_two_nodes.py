from pyspark.sql import SparkSession
from collections import Counter
import socket
import time

spark = SparkSession.builder.appName("ChEMBL_Two_Node_Check").getOrCreate()
sc = spark.sparkContext

def identify_node(rows):
    import socket
    import time
    count = sum(1 for _ in rows)
    time.sleep(1)
    yield (socket.gethostname(), count)

results = sc.parallelize(range(280), 56).mapPartitions(identify_node).collect()

print("\n=== TWO-NODE SPARK VERIFICATION ===")
print("Spark master:", sc.master)
print("Task host distribution:", dict(Counter(host for host, _ in results)))
print("Total processed:", sum(count for _, count in results))
print("Distinct hosts:", len(set(host for host, _ in results)))

spark.stop()
