# GlobalMart coursework portfolio

Big Data Analytics, 6DATA006W.1. Sanujana, student ID w21204955, Track ODD (last digit 5).

## Coursework phases

| Phase | What it does | Start here |
| --- | --- | --- |
| 1. Lakehouse | Keeps the original records, cleans and summarises them, tracks price changes, and compares two Spark execution plans. | [Bronze load](phase1_lakehouse/01_bronze.py), [Spark comparison](phase1_lakehouse/05_plans.py) |
| 2. Streaming | Sends simulated shopping events, groups them in ten-second windows, and logs warnings for negative average satisfaction. | [Event producer](phase2_streaming/producer.py), [Window query](phase2_streaming/shopping_windows.sql), [Blob-triggered function](phase2_streaming/blob_validation/function_app.py) |
| 3. Serving and dashboard | Measures the cost of Cosmos DB reads, runs three Azure Data Explorer queries, and filters product ratings in Streamlit. | [Cosmos benchmarks](phase3_serving/cosmos_products.py), [ADX queries](phase3_serving/adx), [Dashboard](phase3_serving/app.py) |
| 4. ML and AI safety | Trains a purchase-intent model, validates a source-grounded JSON summary, and tests the content guard and CI workflow. | [AutoML configuration](phase4_mlops/purchase_intent_automl.yml), [Summary script](phase4_mlops/llm_inference.py), [Safety checks](phase4_mlops/run_content_safety_checks.py), [Workflow](.github/workflows/evaluate.yml) |

## Source and derived fields

The [Predict Consumer Electronics Sales Dataset, version 1](https://www.kaggle.com/datasets/rabieelkharoua/consumer-electronics-sales-dataset/versions/1) was published by Rabie El Kharoua (rabieelkharoua) under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The version was checked on 23 December 2026 UTC against the preserved [native CSV](data/raw/consumer_electronics_sales_data.csv). The publisher describes the data as synthetic. The CSV is unchanged and contains 9,000 rows.

The source columns are ProductID, ProductCategory, ProductBrand, ProductPrice, CustomerAge, CustomerGender, PurchaseFrequency, CustomerSatisfaction and PurchaseIntent. The source checksum and counts are in [source-provenance.json](evidence/source-provenance.json). For a fresh copy, download Kaggle version 1 and place the unmodified CSV in data/raw, then compare the filename and checksum with the provenance record.

Silver keeps the original fields. It uses ProductID as the product key, ProductCategory as the category, ProductPrice as the main metric and price-history field, the 1–5 satisfaction score as the second metric, and PurchaseIntent as the 0/1 label. Record IDs use the file name and sorted source row position. Silver creates timestamps at one-minute intervals and makes search text from the source attributes. The price-change batch and shopping events are simulated. The event producer uses seed 42 and records the UTC replay start for each run.

## Run the portfolio

Use Python 3.11 and install the packages from [requirements.txt](requirements.txt). Spark also requires Java 17 and a Spark-compatible Hadoop setup on Windows.

1. For the lakehouse, run 01_bronze.py through 05_plans.py in order from the repository root. The scripts write local Delta tables. Copy the original file and Delta table folders, including each transaction log, to the bronze, silver and gold ADLS Gen2 containers to reproduce the cloud storage check.
2. For streaming, set EVENTHUB_CONN in the process environment to a Send-only connection for shopping-events. Run producer.py after the Stream Analytics job is running. Use shopping_windows.sql for the job and deploy the blob_validation project with access to streaming-sink and Application Insights.
3. For serving, run export_cosmos_products.py and export_adx_silver.py against the Silver snapshot. Set up Cosmos DB for NoSQL serverless with the /product_id partition key. Run the Cosmos SDK benchmark against the loaded sample and run the numbered KQL files against ProductsSilver on the free ADX cluster.
4. For ML, run prepare_purchase_intent.py to reproduce the category-and-brand split, then submit purchase_intent_automl.yml in Azure ML. Configure the Foundry deployment and credentials through the environment before running llm_inference.py. evaluate.yml runs Ruff and unit tests offline when you push.

### Open the dashboard

From the repository root, install the dashboard dependencies and start Streamlit.

```sh
python -m pip install -r phase3_serving/requirements-dashboard.txt
python -m streamlit run phase3_serving/app.py --server.address 127.0.0.1
```

Open [the local dashboard](http://127.0.0.1:8501). The saved Parquet export contains the same 1,000 products verified in Cosmos DB. Set COSMOS_ENDPOINT and sign in with Azure CLI to use live data. The sidebar filters by category and rating. Reset filters brings back the full sample.

## Evidence

- Phase 1. [Spark plan and timing extracts](evidence/phase1/spark-plans-with-stages.txt).
- Phase 2. [Producer terminal log](evidence/phase2.1/producer-live-test.txt), [saved window output](evidence/phase2.2/stream-analytics-windows-2026-12-22-0954-utc.json), and [Function validation results](evidence/phase2.3/application-insights-validation-retry.json).
- Phase 3. [Cosmos bulk load](evidence/phase3.1/bulk-upsert.txt), [RU benchmarks](evidence/phase3.1/ru-benchmarks.json), [ADX query results](evidence/phase3.2/adx-query-results.json), and [dashboard screenshot](evidence/phase3.3/product-ratings-sidebar-all-categories.jpg).
- Phase 4. [Model evaluation](evidence/phase4.1/automl-evaluation.json), [validated JSON](evidence/phase4.2/validated-summary.json), [Content Safety decisions](evidence/phase4.3/content-safety-console.txt) and [GitHub Actions run 4](https://github.com/sanujana2007-collab/cw2-21204955-phase4-ci/actions/runs/52560149731).

The benchmark and ADX evidence copies omit the service addresses. The measured results are preserved. Submit the technical report PDF and the 2–3 minute video with the Blackboard ZIP.
