"""Export the cleaned Track ODD Silver snapshot for ADX CSV ingestion."""

import argparse
import csv
import hashlib
import json
from collections import Counter
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F


FIELDS = [
    "record_id", "product_id", "category", "product_brand", "primary_metric",
    "secondary_metric", "target_label", "event_timestamp", "summary_context",
]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()

    source = args.silver.resolve(strict=True).as_uri()
    builder = (
        SparkSession.builder.appName("phase3-adx-silver-export")
        .master("local[4]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.databricks.delta.snapshotPartitions", "4")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        version = DeltaTable.forPath(spark, source).history(1).select("version").first().version
        silver = spark.read.format("delta").option("versionAsOf", version).load(source)
        records = (
            silver.withColumn("product_brand", F.col("ProductBrand"))
            .withColumn("event_timestamp", F.date_format("event_timestamp", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
            .select(*FIELDS)
            .orderBy(F.col("product_id").cast("long"))
            .collect()
        )
    finally:
        spark.stop()

    record_ids = {row.record_id for row in records}
    if (
        not records or len(record_ids) != len(records)
        or any(value is None or value == "" for row in records for value in row)
    ):
        raise ValueError("Silver must contain records with unique record_id and all nine ADX fields")
    if any(row.record_id != f"consumer_electronics_sales_{row.product_id}" for row in records):
        raise ValueError("Rebuild Silver with 02_silver.py before exporting: record IDs must use ProductID")

    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(FIELDS)
        writer.writerows(records)

    timestamps = [row.event_timestamp for row in records]
    report = {
        "delta_version": version,
        "exported_rows": len(records),
        "unique_record_ids": len(record_ids),
        "category_counts": dict(sorted(Counter(row.category for row in records).items())),
        "first_event_utc": min(timestamps),
        "last_event_utc": max(timestamps),
        "csv_sha256": hashlib.sha256(args.output.read_bytes()).hexdigest(),
    }
    result = json.dumps(report, indent=2)
    (args.output.parent / "silver-export.json").write_text(result + "\n", encoding="utf-8")
    print(result)


if __name__ == "__main__":
    main()
