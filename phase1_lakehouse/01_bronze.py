import glob
import os
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

builder = (
    SparkSession.builder.appName("bronze")
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()

source_path = glob.glob("data/raw/*.csv")[0]
# Keep the source columns as text in Bronze. Silver sets their types.
raw = spark.read.option("header", True).csv(source_path)

bronze = (
    raw.withColumn("ingest_timestamp", F.current_timestamp())
       .withColumn("source_file", F.lit(os.path.basename(source_path)))
       .withColumn("source_dataset", F.lit(
           "kaggle:rabieelkharoua/consumer-electronics-sales-dataset"))
)

bronze.write.format("delta").mode("overwrite").save("lakehouse/bronze/electronics_sales")

print("Rows written:", bronze.count())
bronze.show(5, truncate=False)
