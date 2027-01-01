from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

builder = (
    SparkSession.builder.appName("gold")
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

silver = spark.read.format("delta").load("lakehouse/silver/electronics_sales")

gold = (
    silver.groupBy("category", "product_id")
    .agg(
        F.count("*").alias("record_count"),
        F.avg("primary_metric").alias("avg_price_currency_units"),
        F.avg("secondary_metric").alias("avg_satisfaction_1_to_5"),
        F.avg("target_label").alias("purchase_intent_rate"),
    )
)
gold.write.format("delta").mode("overwrite").save("lakehouse/gold/product_summary")
print("Gold rows (category x product_id):", gold.count())
print("Max records in any group:", gold.agg(F.max("record_count")).first()[0])
gold.show(5, truncate=False)

by_category = (
    silver.groupBy("category")
    .agg(
        F.count("*").alias("record_count"),
        F.round(F.avg("primary_metric"), 2).alias("avg_price"),
        F.round(F.avg("secondary_metric"), 2).alias("avg_satisfaction"),
        F.round(F.avg("target_label"), 3).alias("purchase_intent_rate"),
    )
    .orderBy("category")
)
by_category.write.format("delta").mode("overwrite").save("lakehouse/gold/category_summary")
by_category.show(truncate=False)
