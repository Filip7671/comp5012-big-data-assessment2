# COMP 5012 Big Data — Assessment 2: End-to-End Retail Analytics Pipeline

**Author:** Filip Chury  
**GCP Project:** `comp5012-assessment2-517514` (`retail\\\_capstone`)  
---

## Project Overview

This repository contains the end-to-end big data pipeline, analytical SQL queries, PySpark batch and Structured Streaming notebooks, reconciled outputs, executive dashboard visuals, presentation files, and final technical report for **COMP 5012 Assessment 2**.

The solution implements a three-tier **Medallion Lakehouse Architecture (Bronze → Silver → Gold)** across **Google Cloud BigQuery** and **Apache PySpark (Spark 4.0.5)**, reconciling transactional batch sales data (`customers.csv`, `products.csv`, `order\\\_lines.csv`) alongside fault-tolerant incremental event streaming (`events\\\_batch\\\_001.json`, `events\\\_batch\\\_002.json`).

\---

## Key Reconciliation \& Analytical Metrics

* **Raw Order Lines (`raw\\\_order\\\_lines`):** `1,779` rows → deduplicated to `1,773` unique `(order\\\_id, line\\\_no)` keys by latest `ingest\\\_ts` (`6` superseded rows removed).
* **Eligible Sales (`silver\\\_order\\\_lines`):** `1,622` completed lines across `825` distinct orders, totaling **`200,060.80`** in net revenue (verified identically in both BigQuery and PySpark).
* **Audited Rejections (`rejection\\\_log`):** `151` non-eligible latest records logged with explicit primary rejection reasons (`132` non-`Completed` statuses + `19` validation/foreign-key failures).
* **Structured Streaming (`events\\\_batch\\\_001` + `events\\\_batch\\\_002`):** `150` unique valid events after Batch 001 and `167` cumulative unique valid events after restarting from the same `checkpointLocation` with Batch 002 (ANSI-safe timestamp parsing via `try\\\_to\\\_timestamp`).

\---

## Repository Structure

```text
├── README.md                                  # Project overview, metrics \\\& optional video link
├── sql/
│   └── bigquery\\\_analysis.sql                  # Bronze, Silver, Gold, UNNEST \\\& optimization SQL
├── notebooks/
│   └── Assessment\\\_2\\\_BigData.ipynb             # PySpark batch \\\& Structured Streaming (Spark 4.0.5)
├── docs/
│   ├── Report.pdf                             # Final technical report (\\\~3,400 words)
│   ├── Presentation.pptx                      # Presentation deck with speaker notes
│   └── Presentation.pdf                       # Exported presentation slides (PDF)
├── screenshots/
│   ├── bq\\\_query\\\_unnest\\\_result.png             # BigQuery ARRAY\\\_AGG / UNNEST verification
│   ├── bq\\\_optimization\\\_comparison.png         # Baseline vs. filtered query execution
│   └── spark\\\_streaming\\\_checkpoint\\\_restart.png # Checkpoint restart \\\& aggregation output
└── outputs/
    ├── gold\\\_monthly\\\_sales.csv                 # Reconciled 2025 monthly metrics
    ├── gold\\\_category\\\_sales.csv                # Category revenue \\\& unit volume summary
    ├── gold\\\_region\\\_sales.csv                  # Regional revenue \\\& order count summary
    ├── rejection\\\_log.csv                      # Audited non-eligible records \\\& reason codes
    └── charts/
        ├── architecture\\\_diagram.png           # Medallion \\\& hybrid batch/stream diagram
        ├── chart\\\_monthly\\\_revenue.png          # 2025 monthly net revenue trend
        ├── chart\\\_category\\\_revenue.png         # Net revenue by product category
        └── chart\\\_region\\\_revenue.png           # Net revenue \\\& order volume by region


