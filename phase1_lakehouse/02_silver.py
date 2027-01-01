from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

builder = (
    SparkSession.builder.appName("silver")
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.session.timeZone", "UTC")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

bronze = spark.read.format("delta").load("lakehouse/bronze/electronics_sales")
print("Bronze rows:", bronze.count())

typed = (
    bronze
    .withColumn("ProductID", F.trim(F.col("ProductID")))
    .withColumn("ProductPrice", F.col("ProductPrice").cast("double"))
    .withColumn("CustomerAge", F.col("CustomerAge").cast("int"))
    .withColumn("CustomerGender", F.col("CustomerGender").cast("int"))
    .withColumn("PurchaseFrequency", F.col("PurchaseFrequency").cast("int"))
    .withColumn("CustomerSatisfaction", F.col("CustomerSatisfaction").cast("double"))
    .withColumn("PurchaseIntent", F.col("PurchaseIntent").cast("int"))
)

valid = typed.filter(F.col("ProductID").isNotNull() & (F.col("ProductID") != ""))
print("Rejected (empty product_id):", typed.count() - valid.count())

# Numeric product order is used only for the simulated timestamps.
w = Window.orderBy(F.col("ProductID").cast("long"))
valid = valid.withColumn("row_position", F.row_number().over(w))

BASE_EPOCH = 1767225600  # 2026-01-01 00:00:00 UTC (fixed start, no randomness)

silver = (
    valid
    .withColumn("record_id", F.concat(F.lit("consumer_electronics_sales_"), F.col("ProductID")))
    .withColumn("product_id", F.col("ProductID").cast("string"))
    .withColumn("category", F.col("ProductCategory"))
    .withColumn("primary_metric", F.col("ProductPrice"))
    .withColumn("secondary_metric", F.col("CustomerSatisfaction"))
    .withColumn("target_label", F.col("PurchaseIntent"))
    # Assign one simulated timestamp per minute from the fixed start.
    .withColumn("event_timestamp",
                F.from_unixtime(F.lit(BASE_EPOCH) + (F.col("row_position") - 1) * 60)
                 .cast("timestamp"))
    # Build the description from the source columns.
    .withColumn("summary_context", F.format_string(
        "Generated summary: product %s is a %s from %s, priced at %.2f, "
        "customer satisfaction %.0f out of 5.",
        F.col("product_id"), F.col("category"), F.col("ProductBrand"),
        F.col("primary_metric"), F.col("secondary_metric")))
    .withColumn("scd_value", F.col("ProductPrice"))
)

total = silver.count()
distinct = silver.select("record_id").distinct().count()
if total != distinct:
    raise ValueError("ProductID must be unique within the source dataset before writing Silver")
print("Silver rows:", total, "| distinct record_id:", distinct)

(silver.write.format("delta").mode("overwrite")
    .partitionBy("category").save("lakehouse/silver/electronics_sales"))

silver.select("record_id", "product_id", "category", "primary_metric",
              "secondary_metric", "target_label", "event_timestamp",
              "summary_context").show(5, truncate=False)
