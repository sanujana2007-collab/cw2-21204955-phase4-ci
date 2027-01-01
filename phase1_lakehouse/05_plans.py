import time
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

builder = (
    SparkSession.builder.appName("plans")
    .master("local[4]")
    .config("spark.python.use.daemon", "false")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

silver = spark.read.format("delta").load("lakehouse/silver/electronics_sales")
print("Silver rows:", silver.count())

def build_rdd():
    return (silver.rdd
            .filter(lambda r: r["secondary_metric"] <= 2)
            .map(lambda r: ((r["category"], r["ProductBrand"]), 1))
            .reduceByKey(lambda a, b: a + b))

df_counts = (silver.filter(F.col("secondary_metric") <= 2)
             .groupBy("category", "ProductBrand")
             .count())

rdd_result = dict(build_rdd().collect())
df_result = {(r["category"], r["ProductBrand"]): r["count"] for r in df_counts.collect()}
print("\nLow-satisfaction records:", sum(rdd_result.values()))
print("Groups (category x brand):", len(rdd_result))
print("RDD and DataFrame results identical:", rdd_result == df_result)
print("\nTop 10 groups:")
for key, n in sorted(rdd_result.items(), key=lambda kv: -kv[1])[:10]:
    print("  ", key, n)

print("\nRDD lineage from toDebugString")
print(build_rdd().toDebugString().decode("utf-8"))

print("\nDataFrame execution plan from explain(extended=True)")
df_counts.explain(extended=True)

def timed(fn, repeats=5):
    fn()
    times = []
    for _ in range(repeats):
        t0 = time.perf_counter()
        fn()
        times.append(time.perf_counter() - t0)
    return sum(times) / len(times)

rdd_time = timed(lambda: build_rdd().collect())
df_time = timed(lambda: df_counts.collect())
print("\nAverage time over five measured runs")
print("RDD       : %.3f seconds" % rdd_time)
print("DataFrame : %.3f seconds" % df_time)

print("\nSpark UI is open now: go to http://localhost:4040 in your browser,")
print("open the Jobs tab, click a job, and screenshot the stages.")
input("Press Enter here when you are finished to close Spark... ")
