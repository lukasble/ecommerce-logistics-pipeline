# Olist E-Commerce & Logistics ELT Pipeline

An end-to-end containerized data engineering pipeline built with Docker, Apache Airflow, Snowflake, and Power BI to ingest, transform, and serve the Brazilian E-Commerce dataset (`olistbr/brazilian-ecommerce`) using a Bronze -> Silver -> Gold medallion architecture.

## 1. Purpose

Raw e-commerce and shipment exports span multiple CSV tables with inconsistent formatting, unstandardized types, and raw status/category values. The goal of this project is to turn those raw datasets into a clean star schema and reporting views inside Snowflake, orchestrated reproducibly via Airflow and visualized in Power BI.

## 2. Tech Stack

- Orchestration: Apache Airflow (Docker Compose, local SQLite metadata DB backed by `./db`)
- Data Warehouse: Snowflake (`ECOMMERCE_DB`, `COMPUTE_WH`)
- Visualization & BI: Power BI Desktop
- Language & Libraries: Python (`pandas`, `snowflake-connector-python`, Kaggle API), SQL
- Local Development: Docker Desktop, WSL 2, PowerShell, VS Code

## 3. Concepts & Architecture Overview

### The Dataset (Olist Brazilian E-Commerce)
The pipeline uses the public **Olist Brazilian E-Commerce dataset** (`olistbr/brazilian-ecommerce`), which covers roughly **100,000 orders placed between September 2016 and October 2018** across multiple marketplaces in Brazil (extracted from Kaggle). The source data is split across **9 relational CSV files** covering orders, order items, payments, customer reviews, products, sellers, customers, geolocation coordinates, and Portuguese-to-English product category translations.

### Medallion Architecture (Bronze, Silver, Gold)
- **Bronze (Raw Staging):** Stores raw ingested source data as close to its original form as possible. Keeping raw data untouched preserves source fidelity, makes debugging easier, and lets you re-run transformations safely without re-downloading or guessing original field values.
- **Silver (Cleaned Star Schema):** Standardizes data types, cleans values, translates categories, and organizes tables into a **star schema**—separating measurable events (**fact tables**, such as `FACT_ORDERS` and `FACT_ORDER_ITEMS`) from descriptive context (**dimension tables**, such as `DIM_CUSTOMERS`, `DIM_PRODUCTS`, `DIM_SELLERS`, `DIM_GEOLOCATION`, and `DIM_DATE`). This avoids repeating descriptive attributes and makes joins, filters, and aggregations straightforward.
- **Gold (Business & Reporting Layer):** Provides curated, pre-aggregated views (`VW_MONTHLY_SALES_KPIS`, `VW_CATEGORY_PERFORMANCE`, and `VW_REGIONAL_LOGISTICS_PERFORMANCE`) tailored for BI tools like Power BI and ad-hoc querying, so business metrics are defined in one place rather than rebuilt inside every chart.

### Local Stack vs. AWS Equivalents
This project uses a local, modular stack rather than a single cloud provider's native suite:
- **Local Docker + `./db` / `include/data`** instead of cloud object storage (such as **Amazon S3**) and container/compute services (such as **Amazon ECS** or **AWS Lambda**).
- **Local Apache Airflow** instead of a managed cloud workflow service (such as **Amazon MWAA** or **AWS Step Functions**).
- **Snowflake + Power BI Desktop** instead of an all-AWS analytics stack (such as **Amazon Redshift** + **Amazon QuickSight**).

Keeping the runtime local with Docker Compose and `.env`-managed credentials keeps setup fast, transparent, and low-cost while following the same core data engineering patterns used in cloud environments.

## 4. Step-by-Step Pipeline Walkthrough

```mermaid
flowchart LR
    A[Kaggle API<br/>9 Olist CSVs] --> B[Airflow Task 1<br/>extract_load_bronze]
    B --> C[(Snowflake BRONZE<br/>9 Raw Tables)]
    C --> D[Airflow Task 2<br/>transform_silver]
    D --> E[(Snowflake SILVER<br/>Star Schema: 2 Facts, 5 Dims)]
    E --> F[Airflow Task 3<br/>transform_gold]
    F --> G[(Snowflake GOLD<br/>3 Analytics Views)]
    G --> H[Power BI Desktop<br/>Interactive Dashboard]
```

1. **Extract & Load to Bronze (`include/scripts/extract_load_bronze.py`):** Authenticates via the Kaggle API, downloads and extracts the Olist CSV files into `include/data/olist`, and loads all 9 raw datasets (`CUSTOMERS`, `GEOLOCATION`, `ORDERS`, `ORDER_ITEMS`, `ORDER_PAYMENTS`, `ORDER_REVIEWS`, `PRODUCTS`, `SELLERS`, and `PRODUCT_CATEGORY_NAME_TRANSLATION`) into `ECOMMERCE_DB.BRONZE`.
2. **Transform to Silver Star Schema (`include/scripts/transform_silver_gold.py`):** Cleans raw columns, safely handles mixed numeric/string representations in Snowflake SQL, maps Portuguese product categories to English, builds a date dimension (`DIM_DATE`), and populates the Silver dimension and fact tables in `ECOMMERCE_DB.SILVER`.
3. **Publish Gold Analytics Views (`include/scripts/transform_silver_gold.py`):** Creates reporting views (`VW_MONTHLY_SALES_KPIS`, `VW_CATEGORY_PERFORMANCE`, and `VW_REGIONAL_LOGISTICS_PERFORMANCE`) in `ECOMMERCE_DB.GOLD` for downstream BI consumption.
4. **Orchestrate in Airflow (`dags/olist_pipeline_dag.py`):** Runs `extract_load_bronze >> transform_silver >> transform_gold` with `catchup=False` and retry configuration (`retries=1`, 1-minute retry delay).
5. **Visualize in Power BI (`powerbi/olist-dashboard.pbix`):** Connects Power BI Desktop to the `GOLD` views to build charts for monthly sales trends, product category performance, and regional delivery times.

## 5. Repository Structure

```text
ecommerce-logistics-pipeline/
|-- dags/
|   +-- olist_pipeline_dag.py          # Airflow DAG defining Bronze -> Silver -> Gold tasks
|-- include/
|   +-- scripts/
|       |-- extract_load_bronze.py     # Downloads Olist dataset & loads BRONZE tables
|       +-- transform_silver_gold.py   # Builds SILVER star schema & GOLD views
|-- screenshots/                       # Dashboard & pipeline screenshots for README
|-- db/                                # Persistent Airflow SQLite metadata DB (gitignored)
|-- logs/                              # Airflow task logs (gitignored)
|-- Dockerfile                         # Custom Airflow image with Python & connector deps
|-- docker-compose.yaml                # Airflow services, env vars, and volume mounts
|-- .env                               # Environment variables (not visible on GitHub for security reasons)
|-- .env.example                       # Template for what the required environment variables file looks like
|-- .gitignore                         # Ignores secrets, local data, logs, and DB files
+-- README.md
```

## Results & Analysis

- **Regional Logistics (`VW_REGIONAL_LOGISTICS_PERFORMANCE`):** Sao Paulo (`SP`) leads delivered order volume and revenue with faster average delivery times (~8.76 days) compared to states such as Rio de Janeiro (`RJ`, ~15.31 days) and Rio Grande do Sul (`RS`, ~15.30 days).
- **Monthly Sales & Categories (`VW_MONTHLY_SALES_KPIS`, `VW_CATEGORY_PERFORMANCE`):** Additional summary metrics and dashboard screenshots will be added here next.
