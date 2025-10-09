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
- `dw.fact_order_line` → > 0 rows
- `dw.fact_order_hourly` → > 0 rows
- Totals between both facts ≈ match

Sample output:
```
staging.orders .......... 10
dw.dim_customer ......... 10
dw.fact_order_line ...... 10
dw.fact_order_hourly .... 10
```

---


## Design Diagram
You can view or edit the system architecture on **Excalidraw**:  
 [Open in Excalidraw.com](https://excalidraw.com/)

*(File: `docs/process_design.png`)*

---

## Notes
- This challenge demonstrates **end-to-end orchestration, modeling, and aggregation**.
- Easily extensible to cloud (Azure, AWS, GCP) with managed Airflow and Postgres.
- All SQLs are idempotent and safe for multiple executions.
