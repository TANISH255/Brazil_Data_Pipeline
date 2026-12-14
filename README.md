# Brazil Data Pipeline

A Databricks/PySpark incremental data pipeline for the Brazilian E-Commerce Public Dataset (Olist). The project loads orders, customers, and order items into Unity Catalog tables and records file-level load details.

## Dataset

The source data is included in `src+tgt/`:

- `olist_orders_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_customers_dataset.csv`

`split.py` divides the orders chronologically into 80% `day1` and 20% `day2`, then creates matching split CSV files for each entity under `src+tgt/src/`.

```text
src+tgt/src/
├── orders/
├── customers/
└── order_items/
```

## Pipeline Overview

`Brazil_Data_pipeline.py` is written as a Databricks notebook and:

- Creates the target schema and tables for `orders`, `customers`, and `order_items`
- Creates a `pipeline_run_log` audit table
- Registers source CSV files as temporary Spark views
- Computes normalized row hashes
- Inserts only source files that have not already been loaded
- Writes per-file row counts and load metadata to the run log

The pipeline uses an insert-only `MERGE`: existing `SOURCE_SYSTEM_ID` values are not updated.

## Databricks Setup

The notebook expects Unity Catalog objects with these names:

```text
Catalog: brazil
Source schema: brazil_src_schema
Source volume: brazil_src
Target schema: brazil_tgt_schema
```

The source volume layout is expected to be:

```text
/Volumes/brazil/brazil_src_schema/brazil_src/
├── orders/
├── customers/
└── order_items/
```

Copy the generated CSV folders to the corresponding locations in the Databricks volume. Then run `Brazil_Data_pipeline.py` in a Databricks notebook connected to a cluster with Unity Catalog access.

## Generate Split Data

Run the split script locally from the repository directory:

```bash
python split.py
```

The script requires `pandas`. It reads the three source CSV files from `src+tgt/` and writes the split files to `src+tgt/src/`.

## Target Tables

| Table | Merge key | Main columns |
|---|---|---|
| `brazil.brazil_tgt_schema.orders` | `SOURCE_SYSTEM_ID` | Order ID, customer ID, status, and order timestamps |
| `brazil.brazil_tgt_schema.customers` | `SOURCE_SYSTEM_ID` | Customer and location fields |
| `brazil.brazil_tgt_schema.order_items` | `SOURCE_SYSTEM_ID` | Order/item ID, product, seller, shipping, price, and freight |

Each target table includes the pipeline audit columns `SOURCE_SYSTEM_ID`, `INPUT_FILE_NAME`, `ROW_HASH`, `CREATED_TS`, `LOAD_DATE`, and `CREATED_BY`. Customers also include `edl_last_updated_by` and `edl_last_updated_ts`.

## Requirements

- Databricks Runtime with PySpark
- Unity Catalog with the `brazil` catalog
- The source files uploaded to a Databricks volume
- Python with `pandas` for `split.py`
