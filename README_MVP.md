
# MVP Runbook (Challenge)

## Pre-reqs
- Docker Desktop or Docker Engine
- Ports free: 8080 (Airflow), 5433/5434/5435 (Postgres instances)

## Start
```bash
docker compose -f docker-compose.mvp.yml up -d --build
```

Wait until `ecommerce_db1`, `ecommerce_db2`, and `data_warehouse` are **healthy**, then Airflow services will start.

## Access
- Airflow UI: http://localhost:8080
  - user: `admin` / pass: `admin` (dev only)

## Run the DAG
- Enable and trigger: **ecom_dw_etl**

## Verify
- Connect to `data_warehouse` (localhost:5435, postgres/postgres) and check:
  - `dw.dim_*` tables populated
  - `dw.fact_order_line` and `dw.fact_order_hourly` contain rows

## Stop
```bash
docker compose -f docker-compose.mvp.yml down -v
```
