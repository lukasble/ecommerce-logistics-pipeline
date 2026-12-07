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
