# Retail Omnichannel Data Engineering Lakehouse

**Project type:** Personal portfolio / hands-on implementation using synthetic retail data  
**Platform:** Databricks.com trial workspace  
**Technology:** PySpark, Spark SQL, Delta Lake, Medallion Architecture, Databricks AI/BI dashboards  
**Project schema:** `workspace.retail_lakehouse`

> This portfolio project uses synthetic data generated inside a Databricks notebook. It is not a production client deployment and does not include real POS ingestion, Azure Data Factory, ADLS Gen2, Azure OpenAI, RAG or Vector Search.

## 1. Project summary

Build a retail lakehouse pipeline that generates sample sales and product data, stores raw data in Bronze, validates and transforms it in Silver, processes incremental changes with a watermark and Delta `MERGE`, demonstrates SCD Type 1 and Type 2, reads older Delta versions using Time Travel, creates Gold analytics tables, and visualizes the results in a dashboard.

## 2. Architecture

```text
Spark-generated retail products and sales
                  |
                  v
          BRONZE DELTA TABLES
       bronze_sales / bronze_products
                  |
                  v
         SILVER DATA PROCESSING
 Validation | Quarantine | Deduplication
         line_total calculation
                  |
          +-------+--------+
          |                |
          v                v
    Audit / Watermark   Product history
     audit_run          SCD Type 1 / 2
     watermark_control  dim_products_scd1
                        dim_products_scd2
          |                |
          +-------+--------+
                  v
            GOLD TABLES
 gold_daily_sales / gold_category_sales
 gold_top_products / gold_store_sales
 gold_business_kpis
                  |
                  v
          RETAIL ANALYTICS DASHBOARD
```

## 3. Source data

| Source | Rows | Purpose |
|---|---:|---|
| Normal sales | 5,000 | Base transactions |
| Duplicate sales | 20 | Deduplication test |
| Invalid sales | 3 | Quarantine test |
| Initial raw sales | 5,023 | Initial Bronze sales input |
| Products | 50 | Product source |
| Incremental batch | 15 | Five updates + ten inserts |

## 4. Processing steps

1. Configure the project schema: `workspace.retail_lakehouse`.
2. Generate 50 products and 5,023 raw sales rows.
3. Write `bronze_sales` and `bronze_products` as Delta tables.
4. Validate required IDs, positive quantity/price and non-null dates.
5. Write invalid records to `quarantine_sales` with a rejection reason.
6. Deduplicate sales by `transaction_id` using a Window and `row_number()`.
7. Calculate `line_total = quantity * unit_price` and write Silver tables.
8. Save the initial audit summary and watermark.
9. Append 15 incremental records: update five existing transaction IDs and insert ten new transaction IDs.
10. Filter records newer than the watermark, transform them and MERGE into `silver_sales`.
11. Advance the watermark after successful MERGE.
12. Demonstrate SCD Type 1 overwrite and SCD Type 2 historical versioning for two products.
13. Inspect Delta history and read the earliest retained SCD2 table version.
14. Create Gold analytics tables and reconcile revenue.
15. Configure dashboard visuals from Gold tables.

## 5. Table inventory

| Table | Purpose | Observed rows |
|---|---|---:|
| `bronze_sales` | Raw sales | 5,038 after incremental append |
| `bronze_products` | Raw products | 50 |
| `silver_sales` | Clean sales | 5,010 after incremental MERGE |
| `silver_products` | Clean products | 50 |
| `quarantine_sales` | Invalid sales rows | 3 |
| `audit_run` | Initial run audit summary | 1 |
| `watermark_control` | Last processed source timestamp | 1 control row |
| `staging_product_updates` | Two changed product rows | 2 |
| `dim_products_scd1` | Latest product attributes | 50 |
| `dim_products_scd2` | Product history | 52 (50 current + 2 historical) |
| `gold_daily_sales` | Daily metrics | 90 |
| `gold_category_sales` | Category metrics | 5 |
| `gold_top_products` | Product metrics | 50 (dashboard limits to 10) |
| `gold_store_sales` | Store metrics | 5 |
| `gold_business_kpis` | Overall KPIs | 1 |

## 6. Validation results

| Check | Result |
|---|---:|
| Initial Bronze sales | 5,023 |
| Initial Silver sales | 5,000 |
| Quarantine records | 3 |
| Duplicate copies removed | 20 |
| Bronze after incremental append | 5,038 |
| Silver after incremental MERGE | 5,010 |
| SCD1 rows | 50 |
| SCD2 rows | 52 |
| SCD2 current rows | 50 |
| SCD2 historical rows | 2 |
| Earliest SCD2 snapshot | 50 |
| Gold daily rows | 90 |
| Gold category rows | 5 |
| Gold top-products rows | 50 |
| Gold store rows | 5 |
| Gold KPI rows | 1 |

**Revenue reconciliation:** Silver revenue = `1,094,625.00`; Gold daily revenue = `1,094,625.00`; difference = `0.00` (passed).

## 7. Dashboard

| Widget | Dataset | Configuration |
|---|---|---|
| Daily Revenue Trend | `gold_daily_sales` | Line; X=`transaction_date`; Y=`SUM(total_revenue)` |
| Category-wise Revenue | `gold_category_sales` | Bar; X=`category`; Y=`SUM(total_revenue)` |
| Top 10 Performing Products | `gold_top_products` | Table; product_name, units_sold, total_revenue; revenue descending; LIMIT 10 |
| Store-wise Revenue Performance | `gold_store_sales` | Bar; X=`store_id` categorical; Y=`SUM(total_revenue)` |
| Retail Business Performance KPIs | `gold_business_kpis` | Table; overall_revenue, total_transactions, total_units_sold, average_transaction_value, unique_products, active_stores |

Dashboard widget configurations were created and checked during the build. Confirm the final publish action in the Databricks workspace.

## 8. Interview concepts

- **Medallion:** Bronze raw, Silver cleaned, Gold business-ready.
- **Watermark:** Saved timestamp or sequence that identifies source changes after the last processed point.
- **Delta MERGE:** Updates matched keys and inserts unmatched keys.
- **SCD Type 1:** Overwrites old attribute values.
- **SCD Type 2:** Retains history using effective dates and a current-row flag.
- **Time Travel:** Reads a previous retained Delta table version.
- **Quarantine:** Stores records that fail validation.
- **Reconciliation:** Confirms that business measures remain consistent across layers.

## 9. Production improvements

This is a portfolio simulation. A production version should add real source ingestion, orchestration with Workflows or ADF, robust late-arriving-data handling, per-run audit logging, retry-safe watermark logic, atomic/recoverable SCD2 processing, Unity Catalog access controls, monitoring/alerts, automated tests and CI/CD. Do not claim these additions are implemented unless you build them.
