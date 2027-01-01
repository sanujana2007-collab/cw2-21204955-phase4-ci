from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

builder = (
    SparkSession.builder.appName("scd2")
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

DIM_PATH = "lakehouse/gold/Dim_ProductState"
silver = spark.read.format("delta").load("lakehouse/silver/electronics_sales")

# Give every original price the same generated start date.
initial = (
    silver.select("product_id", "scd_value")
    .withColumn("valid_from", F.lit("2026-01-01 00:00:00").cast("timestamp"))
    .withColumn("valid_to", F.lit(None).cast("timestamp"))
    .withColumn("is_current", F.lit(True))
)
initial.write.format("delta").mode("overwrite").save(DIM_PATH)
print("Initial rows:", initial.count())

# Leave every fifth price unchanged so the test can check that the merge skips it.
w = Window.orderBy(F.col("product_id").cast("long"))
base = (silver.select("product_id", "scd_value")
        .withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") <= 500))
changes = (base.withColumn(
    "new_value",
    F.when(F.col("rn") % 5 == 0, F.col("scd_value"))
     .otherwise(F.round(F.col("scd_value") * 1.10, 2)))
    .select("product_id", "new_value"))

CHANGE_TS = F.lit("2026-02-01 00:00:00").cast("timestamp")  # Fixed test date

target = DeltaTable.forPath(spark, DIM_PATH)
current = target.toDF().filter("is_current = true").select("product_id", "scd_value")

new_versions = (changes.join(current, "product_id")
                .filter(F.col("new_value") != F.col("scd_value"))
                .select("product_id", F.col("new_value").alias("scd_value")))
n_changed = new_versions.count()
print("Products in batch: 500 | actually changed:", n_changed)

sample_id = new_versions.orderBy(F.col("product_id").cast("long")).first()["product_id"]
print("\nPrice history before the merge for product", sample_id)
target.toDF().filter(F.col("product_id") == sample_id).orderBy("valid_from").show(truncate=False)

# The keyed row closes the current price. Its null-key copy inserts the new price.
staged = (new_versions.withColumn("merge_key", F.col("product_id"))
          .unionByName(new_versions.withColumn("merge_key", F.lit(None).cast("string"))))

(target.alias("t")
    .merge(staged.alias("s"), "t.product_id = s.merge_key AND t.is_current = true")
    .whenMatchedUpdate(set={"is_current": F.lit(False), "valid_to": CHANGE_TS})
    .whenNotMatchedInsert(values={
        "product_id": "s.product_id",
        "scd_value": "s.scd_value",
        "valid_from": CHANGE_TS,
        "valid_to": F.lit(None).cast("timestamp"),
        "is_current": F.lit(True)})
    .execute())

dim = spark.read.format("delta").load(DIM_PATH)
print("Price history after the merge for product", sample_id)
dim.filter(F.col("product_id") == sample_id).orderBy("valid_from").show(truncate=False)
print("Total rows:", dim.count())
print("Current rows:", dim.filter("is_current = true").count())
print("Closed rows:", dim.filter("is_current = false").count())
print("Products with more than one current row (must be 0):",
      dim.filter("is_current = true").groupBy("product_id").count().filter("count > 1").count())

DeltaTable.forPath(spark, DIM_PATH).history().select("version", "timestamp", "operation").show(truncate=False)
