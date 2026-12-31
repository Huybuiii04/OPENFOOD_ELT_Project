# OpenFood Data Warehouse Project

[![CI](https://github.com/Huybuiii04/OPENFOOD_ELT_Project/actions/workflows/ci.yml/badge.svg)](https://github.com/Huybuiii04/OPENFOOD_ELT_Project/actions/workflows/ci.yml)

## 📋 Project Overview

This project builds a **complete Data Warehouse** for OpenFoodFacts data using modern **Medallion Architecture** (RAW → SILVER → GOLD). The project includes a full ETL pipeline, from API crawling to analytics-ready data.

### 🎯 What Has Been Implemented

#### 1. **Data Ingestion & ETL Pipeline**
- **Asynchronous Crawler**: Uses aiohttp to crawl OpenFoodFacts API with up to 10 concurrent requests
- **Checkpoint Tracking**: Monitors crawl progress, resumable on interruptions
- **Rate Limiting**: One request every 6 seconds, matching the API limit of 10 searches per minute
- **Error Handling**: Retries per page and per task; a page that cannot be fetched fails the task

#### 2. **Data Storage & Processing**
- **AWS S3**: Stores raw data as CSV files (10k rows per file)
- **Snowflake**: Main data warehouse with 3 layers
- **dbt**: Transforms data, SCD Type 2 for products

#### 3. **Data Quality & Governance**
- **Data Cleaning**: Removes accents, normalizes text, handles NULLs
- **Dimension Explosion**: Splits comma-separated values into individual rows
- **SCD Type 2**: Historical tracking for products, where attributes can change over time
- **Type 1 Dimensions**: Brands, categories, and countries use stable distinct dimensions because source data only provides names/codes
- **Data Testing**: dbt tests for unique keys, referential integrity, accepted values, and nutrition value ranges

#### 4. **Orchestration & Monitoring**
- **Airflow DAG**: Daily DAG that crawls OpenFoodFacts to S3, then loads new files into Snowflake
- **Docker Compose**: Containerized environment
- **Logging & Monitoring**: Detailed logs for troubleshooting

## 🛠️ Tools & Technologies

| Component | Technology | Purpose |
|-----------|------------|---------|
| **Orchestration** | Apache Airflow | Schedule & monitor ETL jobs |
| **Data Warehouse** | Snowflake | Store & process large datasets |
| **Transformation** | dbt (Data Build Tool) | SQL-based data transformation |
| **Storage** | AWS S3 | Raw data lake storage |
| **Crawling** | Python (aiohttp, asyncio) | Async API data collection |
| **Containerization** | Docker & Docker Compose | Environment consistency |
| **Version Control** | Git | Code management |

## 🏗️ Data Architecture
![Data pipeline: Open Food Facts API to S3, Snowflake and dbt](image.png)

### RAW Layer (Bronze)
- **Source**: OpenFoodFacts API via async crawler
- **Storage**: AWS S3 (CSV files)
- **Snowflake Table**: `FOOD.RAW.PRODUCTS_RAW`
- **Volume**: up to 100k products per crawl cycle (1,000 pages of 100)
- **Loading**: The `load_to_snowflake` task copies only new files; `loaded_at` records when each file was written to S3

### SILVER Layer (Cleaning & Staging)
- **Transformations**:
  - Text normalization (remove accents and punctuation; lowercase except product names; non-Latin names are kept)
  - Deduplication by product ID, keeping the latest `loaded_at`
  - NULL handling & data validation (impossible energy or sugar values become NULL)
  - Explode dimensions (brands, categories, countries)
- **Tables**:
  - `STG_PRODUCTS`: one row per product
  - `STG_BRANDS`: one row per product and brand
  - `STG_CATEGORIES`: one row per product and category
  - `STG_COUNTRIES`: one row per product and country

### GOLD Layer (Analytics Ready)
- **SCD Type 2 Dimension**:
  - `DIM_PRODUCT`: Product master with history using snapshot records
- **Type 1 Dimensions**:
  - `DIM_BRAND`: Distinct brand dimension
  - `DIM_CATEGORY`: Distinct category dimension
  - `DIM_COUNTRY`: Distinct country dimension
- **Fact Table**:
  - `FACT_NUTRITION`: Nutrition metrics (energy in kJ, sugars in g, per 100g), one row per product
- **Bridge Tables**:
  - `BRIDGE_PRODUCT_BRAND`, `BRIDGE_PRODUCT_CATEGORY`, `BRIDGE_PRODUCT_COUNTRY`: join to the fact on `product_id`

![Star schema: fact_nutrition, dimensions and bridge tables](starschema.png)

## ✅ Problems Solved In This Repo

This project now handles these data warehouse problems:

- **API ingestion at scale**: Async crawler collects OpenFoodFacts data with retries, timeout handling, checkpointing, and S3 uploads.
- **Raw data landing**: CSV batches are stored in S3 under the bronze layer for reproducible raw ingestion.
- **Warehouse loading**: Snowflake external stage and `COPY INTO` load S3 data into `FOOD.RAW.PRODUCTS_RAW`.
- **Text normalization**: SILVER models clean product names, brands, categories, countries, ingredients, and invalid nutrition values.
- **Multi-value fields**: Comma-separated brands, categories, and countries are exploded into relational staging tables.
- **Duplicate products**: `STG_PRODUCTS` deduplicates product records by product ID before downstream modeling.
- **Product history**: `DIM_PRODUCT` keeps SCD Type 2 history with `valid_from`, `valid_to`, and `is_current`.
- **Correct dimension grain**: Brand/category/country dimensions use Type 1 distinct records because source data has no stable ID or changing attributes for those entities.
- **Stable fact keys**: `FACT_NUTRITION` uses deterministic surrogate keys instead of run-order-based row numbers.
- **Many-to-many relationships**: Bridge tables model product-to-brand, product-to-category, and product-to-country relationships.
- **Data quality checks**: dbt tests validate uniqueness, not-null fields, accepted nutriscore values, fact-to-dimension relationships, bridge uniqueness, and invalid nutrition ranges.
- **Orchestration**: Airflow DAG schedules crawl → S3 → Snowflake with automatic retries. A page that cannot be fetched fails the task instead of being skipped.

## 🚀 How to Run the Project

### Prerequisites
- Python 3.11+
- Docker & Docker Compose
- AWS S3 credentials
- Snowflake account
- dbt CLI

### Setup Steps

1. **Clone & Setup Environment**
   ```bash
   git clone <repo-url>
   cd DE_Project3
   ```

2. **Configure Environment Variables**
   ```bash
   cp .env.example .env   # then fill in the values
   pip install -r requirements.txt
   ```

3. **Set up Snowflake (once)**

   Run `snowflakescript.sql` in a Snowflake worksheet. It creates the database, S3 stage and RAW table.

4. **Start Airflow**
   ```bash
   docker compose up -d
   # http://localhost:8080 - log in with AIRFLOW_ADMIN_USER / AIRFLOW_ADMIN_PASSWORD (default admin / admin)
   ```

5. **Crawl and load**
   ```bash
   # Crawl to S3, then load into FOOD.RAW.PRODUCTS_RAW
   docker exec airflow-scheduler airflow dags unpause crawl_to_s3_v27
   ```

6. **Transform with dbt**
   ```bash
   cd openfood_project
   dbt deps
   dotenv -f ../.env run -- dbt debug --profiles-dir .
   # Runs models, snapshot and tests in dependency order
   dotenv -f ../.env run -- dbt build --profiles-dir .
   ```

## 🧪 Tests

No AWS or Snowflake account is needed. The crawler runs against a fake API and S3. The dbt SQL runs on DuckDB, with stand-ins for `FLATTEN` and the snapshot.

```bash
pip install -r requirements-dev.txt
(cd openfood_project && dotenv -f ../.env run -- dbt deps --profiles-dir .)
pytest
```

GitHub Actions runs these tests on every push, checks the DAG in the project's Airflow image, and scans for committed secrets.

## 📊 Sample Queries

### Top products by nutriscore
```sql
SELECT
    p.product_name,
    p.nutriscore_grade,
    COUNT(DISTINCT pb.brand_sk) as brand_count
FROM GOLD.DIM_PRODUCT p
LEFT JOIN GOLD.BRIDGE_PRODUCT_BRAND pb ON p.product_id = pb.product_id
WHERE p.is_current = true
GROUP BY p.product_id, p.product_name, p.nutriscore_grade
ORDER BY p.nutriscore_grade;
```

### Nutrition analysis by brand
```sql
SELECT
    b.brand_name,
    AVG(f.energy_100g) as avg_energy_kj,
    AVG(f.sugars_100g) as avg_sugars
FROM GOLD.DIM_BRAND b
JOIN GOLD.BRIDGE_PRODUCT_BRAND pb ON b.brand_sk = pb.brand_sk
JOIN GOLD.FACT_NUTRITION f ON pb.product_id = f.product_id
GROUP BY b.brand_name
ORDER BY avg_energy_kj DESC;
```

## 🔧 Troubleshooting

### Common Issues
- **Airflow DAG not running**: Check `docker logs airflow-scheduler`
- **dbt connection error**: Run `dotenv -f ../.env run -- dbt debug --profiles-dir .` in `openfood_project`
- **Snapshot slow**: Increase Snowflake warehouse size to LARGE
- **S3 upload fails**: Verify AWS credentials

### Performance Tuning
- **Warehouse size**: `ALTER WAREHOUSE COMPUTE_WH SET WAREHOUSE_SIZE = 'LARGE';`
- **dbt threads**: `dbt build --threads 8`

## 📞 Contact & Support

Project: OpenFood Data Warehouse
Author: Huybuiii04
Date: November 2025
