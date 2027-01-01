"""Read the Phase 1 Silver Delta snapshot and export the Cosmos DB sample."""

import argparse
import json
import math
from collections import Counter
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver", type=Path, required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--limit", type=int, default=1000)
    args = parser.parse_args()
    if not 1 <= args.limit <= 1000:
        parser.error("--limit must be between 1 and 1000")

    silver_uri = args.silver.resolve(strict=True).as_uri()
    builder = (
        SparkSession.builder.appName("phase3-cosmos-silver-export")
        .master("local[4]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.databricks.delta.snapshotPartitions", "4")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        version = DeltaTable.forPath(spark, silver_uri).history(1).select("version").first().version
        silver = spark.read.format("delta").option("versionAsOf", version).load(silver_uri)
        products = silver.select(
            F.col("product_id").alias("id"),
            "product_id", "category", "primary_metric", "secondary_metric", "target_label",
        )
        totals = products.agg(
            F.count("*").alias("rows"),
            F.countDistinct("product_id").alias("distinct_product_ids"),
        ).first()
        silver_categories = {row.category: row["count"] for row in products.groupBy("category").count().collect()}
        sample = products.orderBy(F.col("product_id").cast("long"), "product_id").limit(args.limit)
        documents = [row.asDict() for row in sample.collect()]
    finally:
        spark.stop()

    if not documents or totals.rows != totals.distinct_product_ids:
        raise ValueError("Expected Silver to contain unique, non-null product IDs and at least one product")
    for doc in documents:
        if (
            not doc["id"] or not doc["id"].isascii() or not doc["id"].isdecimal()
            or not doc["category"] or doc["target_label"] not in (0, 1)
            or any(doc[field] is None or not math.isfinite(doc[field])
                   for field in ("primary_metric", "secondary_metric"))
        ):
            raise ValueError(f"Unexpected Silver fields for product {doc['id']!r}")

    args.evidence.mkdir(parents=True, exist_ok=True)
    with (args.evidence / "silver-products.jsonl").open("w", encoding="utf-8", newline="\n") as out:
        for doc in documents:
            out.write(json.dumps(doc, allow_nan=False) + "\n")

    summary = {
        "source": "lakehouse/silver/electronics_sales",
        "delta_version": version,
        "selection": "Ascending numeric product_id, limited to the requested sample size",
        "silver_rows": totals.rows,
        "silver_distinct_product_ids": totals.distinct_product_ids,
        "silver_category_counts": silver_categories,
        "sample_documents": len(documents),
        "sample_distinct_product_ids": len({doc["product_id"] for doc in documents}),
        "sample_category_counts": dict(Counter(doc["category"] for doc in documents)),
        "first_product_id": documents[0]["product_id"],
        "last_product_id": documents[-1]["product_id"],
    }
    report = json.dumps(summary, indent=2, sort_keys=True)
    (args.evidence / "silver-cardinality.json").write_text(report + "\n", encoding="utf-8")
    print(report)


if __name__ == "__main__":
    main()
