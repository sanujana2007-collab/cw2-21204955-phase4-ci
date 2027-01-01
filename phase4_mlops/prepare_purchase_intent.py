"""Create reproducible, group-disjoint MLTable inputs for PurchaseIntent AutoML."""

import argparse
import csv
import hashlib
import json
import random
from collections import Counter
from pathlib import Path


FEATURES = (
    "ProductCategory", "ProductBrand", "ProductPrice", "CustomerAge", "CustomerGender",
    "PurchaseFrequency", "CustomerSatisfaction",
)
TARGET = "PurchaseIntent"
FIELDS = (*FEATURES, TARGET)
SEED = 21204955
MLTABLE = """$schema: https://azuremlschemas.azureedge.net/latest/MLTable.schema.json
paths:
  - file: ./records.csv
transformations:
  - read_delimited:
      delimiter: ','
      header: all_files_same_headers
      infer_column_types: true
"""


def group_key(row):
    return row["ProductCategory"], row["ProductBrand"]


def prepare(source, output, summary_path):
    with source.open(encoding="utf-8-sig", newline="") as file:
        records = list(csv.DictReader(file))
    if not 1 <= len(records) <= 10000:
        raise ValueError("Expected 1 to 10,000 native observations")
    for row in records:
        if not all(row.get(field, "").strip() for field in ("ProductID", *FIELDS)) or row[TARGET] not in {"0", "1"}:
            raise ValueError("Every observation needs the native features and a binary PurchaseIntent label")

    ids = {row["ProductID"] for row in records}
    if len(ids) != len(records):
        raise ValueError("Repeated ProductID values must be reviewed before preparing the splits")

    categories = sorted({row["ProductCategory"] for row in records})
    brands = sorted({row["ProductBrand"] for row in records})
    if len(categories) != 5 or len(brands) != 5 or len({group_key(row) for row in records}) != 25:
        raise ValueError("The coursework split expects the complete five-category by five-brand grid")

    # Each fold has one group per category and one per brand. No labels are used to assign folds.
    rng = random.Random(SEED)
    rng.shuffle(categories)
    rng.shuffle(brands)
    fold_by_group = {
        (category, brand): (i + j) % 5
        for i, category in enumerate(categories)
        for j, brand in enumerate(brands)
    }
    split_by_fold = ("test", "validation", "train", "train", "train")
    splits = {name: [] for name in ("train", "validation", "test")}
    for row in records:
        splits[split_by_fold[fold_by_group[group_key(row)]]].append(row)

    report = {
        "source_file": source.name,
        "source_sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
        "native_observations": len(records),
        "native_unique_product_ids": len(ids),
        "target": TARGET,
        "features": FEATURES,
        "class_counts": dict(sorted(Counter(row[TARGET] for row in records).items())),
        "group_key": ["ProductCategory", "ProductBrand"],
        "group_count": len(fold_by_group),
        "fold_seed": SEED,
        "groups_shared_between_splits": 0,
        "splits": {},
    }
    for name, rows in splits.items():
        counts = Counter(row[TARGET] for row in rows)
        if set(counts) != {"0", "1"}:
            raise ValueError(f"Both classes must be represented in {name}")
        groups = sorted({group_key(row) for row in rows})
        split_dir = output / name
        split_dir.mkdir(parents=True, exist_ok=True)
        csv_path = split_dir / "records.csv"
        with csv_path.open("w", encoding="utf-8", newline="") as file:
            writer = csv.DictWriter(file, fieldnames=FIELDS, extrasaction="ignore", lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        (split_dir / "MLTable").write_text(MLTABLE, encoding="utf-8")
        report["splits"][name] = {
            "rows": len(rows),
            "class_counts": dict(sorted(counts.items())),
            "positive_fraction": round(counts["1"] / len(rows), 6),
            "group_count": len(groups),
            "groups": [dict(zip(report["group_key"], group)) for group in groups],
            "csv_sha256": hashlib.sha256(csv_path.read_bytes()).hexdigest(),
        }

    summary = json.dumps(report, indent=2)
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    summary_path.write_text(summary + "\n", encoding="utf-8")
    print(summary)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path("data/raw/consumer_electronics_sales_data.csv"))
    parser.add_argument("--output", type=Path, default=Path("phase4_mlops/automl_data"))
    parser.add_argument("--summary", type=Path, default=Path("evidence/phase4.1/split-summary.json"))
    args = parser.parse_args()
    prepare(args.source, args.output, args.summary)


if __name__ == "__main__":
    main()
