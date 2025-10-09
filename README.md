# Data Engineering Challenge — Elvis Aron

## Architecture Overview
This project builds a **miniature eCommerce Data Platform** using:
- **PostgreSQL** (3 containers: 2 sources + 1 data warehouse)
- **Apache Airflow** for orchestration
- **Docker Compose** for full environment orchestration
- **Python + psycopg2** for ETL logic inside Airflow

> Objective: Ingest transactional data from two operational databases (DB1, DB2) into a centralized **Data Warehouse (DW)** designed with **staging**, **dimensional modeling**, and **fact aggregation** layers.

---

## Project Structure

```
elvis_chg
├── airflow/
│   ├── dags/
│   │   └── ecom_dw_etl.py        # Main Airflow DAG (ETL pipeline)
│   ├── logs/                     # Airflow logs
│
├── database/
│   ├── 000/
│   │   ├── init_db1.sql          # Source DB1: customers, orders, order_items
│   │   ├── init_db2.sql          # Source DB2: product_descriptions
│   │   └── init_warehouse.sql    # DW schema creation (staging, dim, fact)
│   └── validation.sql            # Post-run validation script
│
├── docs/
│   ├── process_design.md         # ETL design notes
│   └── process_design.png        # Architecture diagram (Excalidraw export)
│
├── scripts/
│   └── init_airflow.sh           # Bootstraps Airflow DB and user
│
├── .env                          # Environment variables
├── docker-compose.mvp.yml         # Full stack definition
├── Dockerfile.airflow             # Custom Airflow image
├── README_MVP.md                  # This file
├── data_engineer.md               # Technical notes for the challenge
└── requirements.txt               # Python deps (psycopg2, airflow, etc.)
```

---

## Environment Setup

### Clone and Build

```bash
git clone https://github.com/elvisaronsp/data-engineer-challenge.git
cd data-engineer-challenge
docker compose -f docker-compose.mvp.yml up -d --build
```

Wait until all containers are healthy (`docker ps` should show okfor all).

---

### Access Airflow

- URL: http://localhost:8080  
- Default user: `airflow` / `airflow`
- Admin user: `admin` / `admin`
- DAG: `ecom_dw_etl`

Enable and trigger it manually.

---

##  Pipeline Flow

| Step | Task | Description |
|------|------|--------------|
| 1. | `extract_db1_to_staging` | Extracts **customers**, **orders**, **order_items** from DB1 |
| 2. | `extract_db2_to_staging` | Extracts **product_descriptions** from DB2 |
| 3. | `seed_currency_rates_from_orders` | Seeds demo rates (USD, BRL, EUR) into `staging.currency_rates` |
| 4. | `transform_staging_to_dw` | Loads all **dims** and **fact_order_line** (with USD conversion) |
| 5. | `aggregate_hourly_to_dw` | Aggregates metrics into **dw.fact_order_hourly** |

---

## Database Model

**Schemas:**
- `staging` → Raw ingestion from source DBs
- `dw` → Star schema (dim_customer, dim_product, dim_date, dim_time, fact_order_line, fact_order_hourly)

**Currency logic:**
- Joins each order with `staging.currency_rates` using `order_date` + `currency`
- Missing rates default to 1.0 (assumed USD)

---

## Validation

After DAG execution, run:

```bash

docker exec -it data_warehouse psql -U postgres -d postgres -f /docker-entrypoint-initdb.d/validation.sql

```

Expected results:

[STAGING COUNTS]
            table             | row_count 
------------------------------+-----------
 staging.customers            |         0
 staging.orders               |         0
 staging.order_items          |         0
 staging.product_descriptions |         0
 staging.currency_rates       |         0
(5 rows)


[DIM TABLE COUNTS]
      table      | row_count 
-----------------+-----------
 dw.dim_customer |         0
 dw.dim_product  |         0
 dw.dim_date     |         0
 dw.dim_time     |        24
(4 rows)


[FACT_ORDER_LINE – AMOSTRA]
 order_id | order_item_id | quantity | unit_price_usd | total_price_usd | created_at 
----------+---------------+----------+----------------+-----------------+------------
(0 rows)


[FACT_ORDER_LINE – TOTALIZAÇÃO]
 total_lines | distinct_orders | total_revenue_usd | total_items 
-------------+-----------------+-------------------+-------------
           0 |               0 |                   |            
(1 row)


[FACT_ORDER_HOURLY – AMOSTRA]
 date_key | time_key | full_date | hour_of_day | total_orders | total_revenue_usd | items_sold 
----------+----------+-----------+-------------+--------------+-------------------+------------
(0 rows)


[FACT_ORDER_HOURLY – TOTALIZAÇÃO]
 rows_in_agg | total_orders_sum | total_revenue_sum | total_items_sum 
-------------+------------------+-------------------+-----------------
           0 |                  |                   |                
(1 row)


[CROSS CHECK]
      source       | total_revenue_usd | total_items 
-------------------+-------------------+-------------
 fact_order_line   |                   |            
 fact_order_hourly |                   |            
(2 rows)


 VALIDATION COMPLETE – All queries executed successfully.
root@lnxubt:~/elvis_test/elvis_chg# 
root@lnxubt:~/elvis_test/elvis_chg# docker exec -it data_warehouse psql -U postgres -d postgres -f /docker-entrypoint-initdb.d/validation.sql
SET

[STAGING COUNTS]
            table             | row_count 
------------------------------+-----------
 staging.customers            |        10
 staging.orders               |        10
 staging.order_items          |        10
 staging.product_descriptions |        20
 staging.currency_rates       |        30
(5 rows)


[DIM TABLE COUNTS]
      table      | row_count 
-----------------+-----------
 dw.dim_customer |        10
 dw.dim_product  |        20
 dw.dim_date     |        10
 dw.dim_time     |        24
(4 rows)


[FACT_ORDER_LINE – AMOSTRA]
 order_id | order_item_id | quantity | unit_price_usd | total_price_usd |          created_at           
----------+---------------+----------+----------------+-----------------+-------------------------------
     1001 |         20001 |        1 |          30.00 |           30.00 | 2025-10-09 20:29:36.647565+00
     1001 |         20002 |        2 |          60.00 |          120.00 | 2025-10-09 20:29:36.647565+00
     1002 |         20003 |        1 |        1200.00 |         1200.00 | 2025-10-09 20:29:36.647565+00
     1003 |         20004 |        1 |        2750.00 |         2750.00 | 2025-10-09 20:29:36.647565+00
     1004 |         20005 |        3 |         800.00 |         2400.00 | 2025-10-09 20:29:36.647565+00
     1005 |         20006 |        2 |          44.00 |           88.00 | 2025-10-09 20:29:36.647565+00
     1006 |         20007 |        1 |         110.00 |          110.00 | 2025-10-09 20:29:36.647565+00
     1007 |         20008 |        1 |         550.00 |          550.00 | 2025-10-09 20:29:36.647565+00
     1008 |         20009 |        2 |         218.90 |          437.80 | 2025-10-09 20:29:36.647565+00
     1009 |         20010 |        1 |         150.00 |          150.00 | 2025-10-09 20:29:36.647565+00
(10 rows)


[FACT_ORDER_LINE – TOTALIZAÇÃO]
 total_lines | distinct_orders | total_revenue_usd | total_items 
-------------+-----------------+-------------------+-------------
          10 |               9 |           7835.80 |          15
(1 row)


[FACT_ORDER_HOURLY – AMOSTRA]
 date_key | time_key | full_date  | hour_of_day | total_orders | total_revenue_usd | items_sold 
----------+----------+------------+-------------+--------------+-------------------+------------
        3 |       21 | 2025-09-29 |          20 |            1 |            150.00 |          3
       10 |       21 | 2025-09-30 |          20 |            1 |           1200.00 |          1
        7 |       21 | 2025-10-01 |          20 |            1 |           2750.00 |          1
        1 |       21 | 2025-10-02 |          20 |            1 |           2400.00 |          3
        9 |       21 | 2025-10-03 |          20 |            1 |             88.00 |          2
        8 |       21 | 2025-10-04 |          20 |            1 |            110.00 |          1
        4 |       21 | 2025-10-05 |          20 |            1 |            550.00 |          1
        2 |       21 | 2025-10-06 |          20 |            1 |            437.80 |          2
        5 |       21 | 2025-10-07 |          20 |            1 |            150.00 |          1
(9 rows)


[FACT_ORDER_HOURLY – TOTALIZAÇÃO]
 rows_in_agg | total_orders_sum | total_revenue_sum | total_items_sum 
-------------+------------------+-------------------+-----------------
           9 |                9 |           7835.80 |              15
(1 row)


[CROSS CHECK]
      source       | total_revenue_usd | total_items 
-------------------+-------------------+-------------
 fact_order_line   |           7835.80 |          15
 fact_order_hourly |           7835.80 |          15
(2 rows)

---


## Design Diagram
*File: `docs/process_design.png`*

---

## Notes
- This challenge demonstrates **end-to-end orchestration, modeling, and aggregation**.
- Easily extensible to cloud (Azure, AWS, GCP) with managed Airflow and Postgres.
- All SQLs are idempotent and safe for multiple executions.
