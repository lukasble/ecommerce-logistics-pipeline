# Olist E-Commerce & Logistics ELT Pipeline

An end-to-end containerized data engineering pipeline built with Docker, Apache Airflow, and Snowflake to ingest, transform, and serve the Brazilian E-Commerce dataset (olistbr/brazilian-ecommerce) using a Bronze -> Silver -> Gold medallion architecture.

## Purpose

Raw e-commerce and shipment exports span multiple CSV tables with inconsistent formatting, unstandardized types, and raw status/category values. The goal of this project is to turn those raw datasets into a clean star schema and reporting views inside Snowflake, orchestrated reproducibly via Airflow so runs can be triggered and monitored consistently.

## Architecture & Step-by-Step Pipeline

Kaggle API (9 CSVs)
        |
        v
Airflow DAG: olist_ecommerce_logistics_pipeline
  |-- 1. extract_load_bronze  --> Snowflake ECOMMERCE_DB.BRONZE (raw tables)
  |-- 2. transform_silver     --> Snowflake ECOMMERCE_DB.SILVER (star schema)
  +-- 3. transform_gold       --> Snowflake ECOMMERCE_DB.GOLD   (analytics views)

1. Extract & Load (include/scripts/extract_load_bronze.py -> BRONZE): Authenticates with Kaggle, downloads and extracts the Olist CSV files into include/data/olist, and loads all 9 raw datasets into ECOMMERCE_DB.BRONZE (CUSTOMERS, GEOLOCATION, ORDERS, ORDER_ITEMS, ORDER_PAYMENTS, ORDER_REVIEWS, PRODUCTS, SELLERS, and PRODUCT_CATEGORY_NAME_TRANSLATION).
2. Transform to Star Schema (include/scripts/transform_silver_gold.py -> SILVER): Cleans raw fields, handles mixed numeric/string representations safely in Snowflake SQL, maps Portuguese product categories to English via translation data, generates a calendar table (DIM_DATE), and builds dimensional and fact tables (DIM_CUSTOMERS, DIM_PRODUCTS, DIM_SELLERS, DIM_GEOLOCATION, DIM_DATE, FACT_ORDERS, and FACT_ORDER_ITEMS).
3. Publish Analytics Views (include/scripts/transform_silver_gold.py -> GOLD): Exposes aggregated SQL views (VW_MONTHLY_SALES_KPIS, VW_CATEGORY_PERFORMANCE, and VW_REGIONAL_LOGISTICS_PERFORMANCE) tailored for BI reporting and ad-hoc analysis.
4. Orchestrate (dags/olist_pipeline_dag.py): Connects extract_load_bronze >> transform_silver >> transform_gold in Airflow with retry settings (retries=1, 1-minute retry delay) and catchup=False.

## Key Engineering Decisions & Why

- Bronze / Silver / Gold Medallion Separation: Keeping raw ingested tables untouched in BRONZE preserves source fidelity and allows re-running transformations safely without re-downloading or guessing raw shapes, while SILVER enforces clean keys, types, and joins, and GOLD keeps reporting aggregations centralized rather than duplicated across BI reports.
- Star Schema in SILVER: Separating FACT_ORDERS and FACT_ORDER_ITEMS from DIM_CUSTOMERS, DIM_PRODUCTS, DIM_SELLERS, DIM_GEOLOCATION, and DIM_DATE avoids repeating descriptive attributes and makes slicing order volume, revenue, product categories, and delivery performance straightforward.
- Dockerized Airflow with Persistent ./db Bind Mount: Running Airflow in Docker keeps the environment consistent across runs, while bind-mounting ./db (alongside dags, include, logs, and plugins) preserves Airflow metadata and local edits across container restarts.
- Idempotent Overwrites & CREATE OR REPLACE: Using table overwrites in BRONZE and CREATE OR REPLACE in SILVER and GOLD keeps repeated local/test runs predictable and self-healing at this dataset scale, with incremental MERGE logic left as a straightforward extension for larger datasets.
- Environment Variables via .env: Storing Snowflake and Kaggle credentials in .env (with .env.example tracked in Git) keeps secrets out of source control and scripts.

## Tech Stack

- Orchestration: Apache Airflow (Docker Compose, local SQLite metadata DB backed by ./db)
- Data Warehouse: Snowflake (ECOMMERCE_DB, COMPUTE_WH)
- Language & Libraries: Python (pandas, snowflake-connector-python, Kaggle API), SQL
- Local Development: Docker Desktop, WSL 2, PowerShell, VS Code

## Repository Structure

```text
ecommerce-logistics-pipeline/
|-- dags/
|   +-- olist_pipeline_dag.py          # Airflow DAG defining Bronze -> Silver -> Gold tasks
|-- include/
|   +-- scripts/
|       |-- extract_load_bronze.py     # Downloads Olist dataset & loads BRONZE tables
|       +-- transform_silver_gold.py   # Builds SILVER star schema & GOLD views
|-- powerbi/
|   +-- olist-dashboard.pbix           # Power BI report connected to GOLD views
|-- screenshots/                       # Dashboard & pipeline screenshots for README
|-- db/                                # Persistent Airflow SQLite metadata DB (gitignored)
|-- logs/                              # Airflow task logs (gitignored)
|-- plugins/                           # Airflow plugins folder
|-- Dockerfile                         # Custom Airflow image with Python & connector deps
|-- docker-compose.yaml                # Airflow services, env vars, and volume mounts
|-- .env.example                       # Template for required environment variables
|-- .gitignore                         # Ignores secrets, local data, logs, and DB files
+-- README.md
```

## Quickstart

1. Configure environment variables:
   Copy-Item .env.example .env
   Fill in your Snowflake connection details and Kaggle credentials in .env.

2. Start Airflow containers:
   docker compose up -d

3. Run the pipeline:
   docker compose exec airflow-webserver airflow dags test olist_ecommerce_logistics_pipeline 2026-12-07
   Or open http://localhost:8080 in your browser and trigger olist_ecommerce_logistics_pipeline from the Airflow UI.

## Results & Analysis

- Regional Logistics (VW_REGIONAL_LOGISTICS_PERFORMANCE): Sao Paulo (SP) leads delivered order volume and revenue with faster average delivery times (~8.76 days) compared to states such as Rio de Janeiro (RJ, ~15.31 days) and Rio Grande do Sul (RS, ~15.30 days).
- Monthly Sales & Categories (VW_MONTHLY_SALES_KPIS, VW_CATEGORY_PERFORMANCE): Additional summary metrics from the Gold views will be added here next.