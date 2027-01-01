"""Upsert the Silver sample and record the three live Cosmos DB RU benchmarks."""

import argparse
import asyncio
import importlib.metadata
import json
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from azure.cosmos.aio import CosmosClient
from azure.identity.aio import AzureCliCredential


FIELDS = ("id", "product_id", "category", "primary_metric", "secondary_metric", "target_label")
PROJECTION = ("id", "product_id", "secondary_metric")
CHARGE_HEADER = "x-ms-request-charge"
UPSERT_CONCURRENCY = 16
QUERY_PAGE_SIZE = 100
LOW_RATING = 2


def read_sample(path):
    documents = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    if not 1 <= len(documents) <= 1000:
        raise ValueError("Expected 1 to 1,000 sample documents")
    ids = set()
    for doc in documents:
        if (
            set(doc) != set(FIELDS) or not isinstance(doc["id"], str)
            or not doc["id"] or doc["id"] != doc["product_id"] or doc["id"] in ids
        ):
            raise ValueError("Expected six serving fields and unique string IDs equal to product_id")
        ids.add(doc["id"])
    return documents


def save_report(path, payload):
    path.write_text(json.dumps(payload, indent=2, allow_nan=False) + "\n", encoding="utf-8")


async def upsert_sample(container, documents, log_path):
    start = time.perf_counter()
    confirmed = 0
    charges = []
    with log_path.open("w", encoding="utf-8", newline="\n") as log:
        def record(message):
            print(message, flush=True)
            log.write(message + "\n")
            log.flush()

        record(f"Started {datetime.now(timezone.utc).isoformat()}")
        record(f"Upserting {len(documents)} Silver documents with concurrency {UPSERT_CONCURRENCY}")
        for offset in range(0, len(documents), UPSERT_CONCURRENCY):
            group = documents[offset:offset + UPSERT_CONCURRENCY]
            responses = await asyncio.gather(
                *(container.upsert_item(body=doc) for doc in group), return_exceptions=True
            )
            failures = []
            for doc, response in zip(group, responses):
                if isinstance(response, BaseException):
                    failures.append((doc["id"], response))
                else:
                    if any(response[field] != doc[field] for field in FIELDS):
                        raise RuntimeError(f"Upsert response differed for product {doc['id']}")
                    confirmed += 1
                    charges.append(Decimal(response.get_response_headers()[CHARGE_HEADER]))
            if failures:
                failed_ids = ", ".join(key for key, _ in failures)
                record(f"Confirmed {confirmed} upserts. Failed product IDs in last group: {failed_ids}")
                raise failures[0][1]
            if confirmed % (UPSERT_CONCURRENCY * 8) == 0 or confirmed == len(documents):
                record(f"Confirmed {confirmed}/{len(documents)} upserts")

        record(f"Completed {confirmed} upserts in {time.perf_counter() - start:.2f} seconds")
        record(f"SDK-reported total write charge: {sum(charges):.2f} RU")


def benchmark_result(operation, partition_key, query, parameters, items, charges):
    if not charges:
        raise RuntimeError(f"No SDK request-charge headers received for {operation}")
    return {
        "operation": operation,
        "partition_key": partition_key,
        "query": query,
        "parameters": parameters,
        "items_returned": len(items),
        "request_charges_ru": [float(charge) for charge in charges],
        "total_ru": float(sum(charges)),
    }


async def measure_query(container, operation, filter_sql, parameters, partition_key=None):
    query = "SELECT c.id, c.product_id, c.secondary_metric FROM c WHERE " + filter_sql
    charges = []

    def capture_charge(headers, _):
        charges.append(Decimal(headers[CHARGE_HEADER]))

    # The async SDK fans out when no partition key is supplied.
    routing = {} if partition_key is None else {"partition_key": partition_key}
    items = [item async for item in container.query_items(
        query=query, parameters=parameters, max_item_count=QUERY_PAGE_SIZE, response_hook=capture_charge, **routing
    )]
    return benchmark_result(operation, partition_key, query, parameters, items, charges), items


def match_documents(returned, expected, fields):
    returned_by_id = {item["id"]: tuple(item[field] for field in fields) for item in returned}
    expected_by_id = {item["id"]: tuple(item[field] for field in fields) for item in expected}
    if len(returned) != len(expected) or returned_by_id != expected_by_id:
        raise RuntimeError(f"Cosmos results did not match Silver input for fields {fields}")


async def run(args, documents):
    async with AzureCliCredential() as credential, CosmosClient(args.endpoint, credential=credential) as client:
        container = client.get_database_client(args.database).get_container_client(args.container)
        settings = await container.read()
        if settings["partitionKey"]["paths"] != ["/product_id"]:
            raise RuntimeError("The target container must use /product_id as its only partition key")
        if args.upsert:
            await upsert_sample(container, documents, args.evidence / "bulk-upsert.txt")

        fields = ", ".join(f"c.{field}" for field in FIELDS)
        live = [item async for item in container.query_items(query=f"SELECT {fields} FROM c")]
        match_documents(live, documents, FIELDS)
        print(f"Verified all six fields in {len(live)} live Cosmos documents against Silver", flush=True)

        sample = documents[0]
        key = sample["product_id"]
        point = await container.read_item(item=sample["id"], partition_key=key)
        match_documents([point], [sample], FIELDS)
        point_summary = benchmark_result(
            "Point read", key, None, {"id": sample["id"]}, [point],
            [Decimal(point.get_response_headers()[CHARGE_HEADER])],
        )

        single_summary, single = await measure_query(
            container, "Projected single-partition query", "c.product_id = @product_id",
            [{"name": "@product_id", "value": key}], partition_key=key,
        )
        match_documents(single, [sample], PROJECTION)

        cross_summary, cross = await measure_query(
            container, "Cross-partition secondary_metric query", "c.secondary_metric <= @threshold",
            [{"name": "@threshold", "value": LOW_RATING}],
        )
        match_documents(cross, [doc for doc in documents if doc["secondary_metric"] <= LOW_RATING], PROJECTION)

    report = {
        "recorded_utc": datetime.now(timezone.utc).isoformat(),
        "endpoint": args.endpoint,
        "database": args.database,
        "container": args.container,
        "partition_key_path": "/product_id",
        "cosmos_sdk_version": importlib.metadata.version("azure-cosmos"),
        "verified_live_documents": len(live),
        "query_max_item_count": QUERY_PAGE_SIZE,
        "charge_header": CHARGE_HEADER,
        "benchmarks": [point_summary, single_summary, cross_summary],
    }
    save_report(args.evidence / "ru-benchmarks.json", report)
    for result in report["benchmarks"]:
        print(f"{result['operation']}: {result['items_returned']} items, {result['total_ru']:.2f} RU")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--database", default="globalmart")
    parser.add_argument("--container", default="products")
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--upsert", action="store_true", help="Load the sample before benchmarking")
    args = parser.parse_args()
    documents = read_sample(args.evidence / "silver-products.jsonl")
    asyncio.run(run(args, documents))


if __name__ == "__main__":
    main()
