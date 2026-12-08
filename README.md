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

## 6. Results & Analysis

### Orchestration & Automated Refresh Value
![Airflow DAG Graph](screenshots/airflow.png)

A core benefit of structuring this workflow as an orchestrated ELT pipeline rather than a manual CSV-to-Power BI import is **reproducibility and automated downstream updates**:
- **Single Source of Truth:** When new source data arrives in `BRONZE`, re-running `olist_ecommerce_logistics_pipeline` automatically rebuilds the `SILVER` star schema and refreshes the `GOLD` reporting views with consistent cleaning and business logic.
- **Zero Manual Rework in BI:** Because Power BI connects directly to the curated `GOLD` views, refreshing the report pulls updated KPIs across all visuals without repeating manual spreadsheet cleanup or risk of formula drift.
- **Observability & Reliability:** Airflow tracks task dependencies, execution history, and retries (`extract_load_bronze >> transform_silver >> transform_gold`), making failures easy to isolate and re-run.

---

### Monthly Revenue & Delivery Trends (`VW_MONTHLY_SALES_KPIS`)
![Monthly Total Revenue](screenshots/TOT_REVENUE.png)

- **Sustained Growth & Black Friday Peak:** Monthly revenue grew steadily throughout 2017—rising from ~137k BRL in January 2017 to a peak of **~1.17M BRL across 7,423 orders in November 2017** (driven by Black Friday)—before stabilizing at roughly **1.0M–1.16M BRL per month** between March and August 2018.
- **Seasonality & Delivery Bottlenecks:** High-volume periods put visible strain on logistics. During the November 2017 spike and Q1 2018 (`2018-02` to `2018-03`), average delivery times rose to **15.2–16.9 days** and on-time delivery dropped to **81.0%–87.6%**, whereas by summer 2018 (`2018-06` to `2018-08`), average delivery improved to **7.7–9.2 days** with **93.8%–98.8%** on-time delivery and higher average review scores (**4.29 / 5.0**).
- *(Note: `2016-09`, `2016-12`, and `2018-09` contain partial boundary records with only 1–2 orders in the source dataset.)*

---

### Product Category Performance (`VW_CATEGORY_PERFORMANCE`)
![Gross Revenue by Product Category](screenshots/GROSS_REVENUE_CAT.png)

- **Top Revenue Drivers:** Revenue is heavily concentrated in a few core categories led by **`health_beauty` (~1.44M BRL)**, **`watches_gifts` (~1.30M BRL)**, **`bed_bath_table` (~1.24M BRL)**, **`sports_leisure` (~1.15M BRL)**, and **`computers_accessories` (~1.05M BRL)**—the only five categories exceeding 1M BRL in gross revenue.
- **Long Tail of Niche Categories:** Outside the top 10–15 categories (such as `furniture_decor`, `housewares`, `cool_stuff`, and `auto`), revenue drops off sharply across dozens of smaller, long-tail segments.

---

### Regional Logistics Performance (`VW_REGIONAL_LOGISTICS_PERFORMANCE`)
![Average Delivery Days by Customer State](screenshots/DELIVERY_TIME.png)

- **Fastest Fulfilment in the Southeast:** **São Paulo (`SP`)** achieves the shortest average actual delivery time at **~8.76 days**, followed by nearby states such as **Minas Gerais (`MG`)** and **Paraná (`PR`)** (~12 days), reflecting dense seller and carrier concentration in southeastern Brazil.
- **Longer Lead Times in Northern & Remote States:** Customers in northern and more remote states—such as **Roraima (`RR`, ~29.4 days)**, **Amapá (`AP`, ~27.2 days)**, **Amazonas (`AM`, ~26.4 days)**, and **Pará (`PA`, ~23.7 days)**—experience roughly **2.5x to 3x longer delivery times** than `SP`, highlighting a clear regional logistics gap.