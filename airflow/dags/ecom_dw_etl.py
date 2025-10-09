"""
eCommerce → Data Warehouse ETL (Final)
Author: Elvis Aron
Airflow: 2.7.x | Postgres: 15

Pipeline:
  [extract_db1_to_staging, extract_db2_to_staging]
      -> seed_currency_rates_from_orders
      -> transform_staging_to_dw
      -> aggregate_hourly_to_dw

Notes:
- Currency conversion: When present, uses staging.currency_rates (currency_from -> 'USD').
  If a rate is missing, falls back to 1.0 (assumes the price is already USD).
- All tasks are idempotent and safe to re-run.
"""

from __future__ import annotations

from datetime import timedelta
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

import psycopg2


# ---------------------------------------------------------------------
# Airflow defaults
# ---------------------------------------------------------------------
default_args = {
    "owner": "elvis.aron",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

# Use the modern "schedule" argument (Airflow 2.7+)
dag = DAG(
    dag_id="ecom_dw_etl",
    description="ETL: eCommerce sources (2x Postgres) -> Postgres DW (staging + dims + facts + hourly agg)",
    default_args=default_args,
    start_date=days_ago(1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["etl", "postgres", "airflow", "ecommerce"],
)

# ---------------------------------------------------------------------
# Connection configs (containers from docker-compose)
# ---------------------------------------------------------------------
DB_SRC1 = dict(host="ecommerce_db1", dbname="postgres", user="postgres", password="postgres")
DB_SRC2 = dict(host="ecommerce_db2", dbname="postgres", user="postgres", password="postgres")
DB_DWH  = dict(host="data_warehouse", dbname="postgres", user="postgres", password="postgres")


# ---------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------
def _connect(cfg: dict):
    return psycopg2.connect(**cfg)


# ---------------------------------------------------------------------
# EXTRACT: DB1 -> staging (customers, orders, order_items)
# ---------------------------------------------------------------------
def extract_db1_to_staging():
    logging.info("==> Extracting DB1 -> staging (customers, orders, order_items)")

    with _connect(DB_SRC1) as conn_src, _connect(DB_DWH) as conn_dw:
        with conn_src.cursor() as csrc, conn_dw.cursor() as cdst:
            # Clean staging tables (safe for MVP/Full reload)
            cdst.execute("TRUNCATE TABLE staging.customers RESTART IDENTITY CASCADE;")
            cdst.execute("TRUNCATE TABLE staging.orders RESTART IDENTITY CASCADE;")
            cdst.execute("TRUNCATE TABLE staging.order_items RESTART IDENTITY CASCADE;")

            # customers
            csrc.execute("SELECT customer_id, first_name, last_name, email, country FROM customers;")
            rows = csrc.fetchall()
            for r in rows:
                cdst.execute("""
                    INSERT INTO staging.customers (customer_id, first_name, last_name, email, country)
                    VALUES (%s, %s, %s, %s, %s);
                """, r)
            logging.info("Loaded customers: %d", len(rows))

            # orders
            csrc.execute("""
                SELECT
                    order_id,
                    customer_id,
                    order_date,
                    order_status,
                    COALESCE(currency, 'USD') AS currency
                FROM orders;
            """)
            rows = csrc.fetchall()
            for r in rows:
                cdst.execute("""
                    INSERT INTO staging.orders (order_id, customer_id, order_date, order_status, currency)
                    VALUES (%s, %s, %s, %s, %s);
                """, r)
            logging.info("Loaded orders: %d", len(rows))

            # order_items
            csrc.execute("""
                SELECT order_item_id, order_id, product_id, quantity, unit_price
                FROM order_items;
            """)
            rows = csrc.fetchall()
            for r in rows:
                cdst.execute("""
                    INSERT INTO staging.order_items (order_item_id, order_id, product_id, quantity, unit_price)
                    VALUES (%s, %s, %s, %s, %s);
                """, r)
            logging.info("Loaded order_items: %d", len(rows))

        conn_dw.commit()

    logging.info("==> DB1 extract complete.")


# ---------------------------------------------------------------------
# EXTRACT: DB2 -> staging (product_descriptions)
# ---------------------------------------------------------------------
def extract_db2_to_staging():
    logging.info("==> Extracting DB2 -> staging (product_descriptions)")

    with _connect(DB_SRC2) as conn_src, _connect(DB_DWH) as conn_dw:
        with conn_src.cursor() as csrc, conn_dw.cursor() as cdst:
            cdst.execute("TRUNCATE TABLE staging.product_descriptions RESTART IDENTITY CASCADE;")

            csrc.execute("""
                SELECT product_id, product_name, category, subcategory, brand
                FROM product_descriptions;
            """)
            rows = csrc.fetchall()
            for r in rows:
                cdst.execute("""
                    INSERT INTO staging.product_descriptions
                        (product_id, product_name, category, subcategory, brand)
                    VALUES (%s, %s, %s, %s, %s);
                """, r)
            logging.info("Loaded product_descriptions: %d", len(rows))

        conn_dw.commit()

    logging.info("==> DB2 extract complete.")


# ---------------------------------------------------------------------
# (Demo) SEED CURRENCY RATES into staging.currency_rates
# - Seeds USD→USD=1.0, BRL→USD=0.20, EUR→USD=1.10 for all distinct order dates
# - Safe no-op if rates already present (UNIQUE(rate_date, currency_from, currency_to))
# ---------------------------------------------------------------------
def seed_currency_rates_from_orders():
    logging.info("==> Seeding currency rates for order dates (USD, BRL, EUR)")

    with _connect(DB_DWH) as conn:
        with conn.cursor() as cur:
            # Seed USD->USD
            cur.execute("""
                INSERT INTO staging.currency_rates (rate_date, currency_from, currency_to, rate)
                SELECT DISTINCT DATE(o.order_date) AS rate_date, 'USD', 'USD', 1.0
                FROM staging.orders o
                ON CONFLICT (rate_date, currency_from, currency_to) DO NOTHING;
            """)

            # Seed BRL->USD (demo rate ~0.20)
            cur.execute("""
                INSERT INTO staging.currency_rates (rate_date, currency_from, currency_to, rate)
                SELECT DISTINCT DATE(o.order_date) AS rate_date, 'BRL', 'USD', 0.20
                FROM staging.orders o
                ON CONFLICT (rate_date, currency_from, currency_to) DO NOTHING;
            """)

            # Seed EUR->USD (demo rate ~1.10)
            cur.execute("""
                INSERT INTO staging.currency_rates (rate_date, currency_from, currency_to, rate)
                SELECT DISTINCT DATE(o.order_date) AS rate_date, 'EUR', 'USD', 1.10
                FROM staging.orders o
                ON CONFLICT (rate_date, currency_from, currency_to) DO NOTHING;
            """)

        conn.commit()

    logging.info("==> Currency seeding complete.")


# ---------------------------------------------------------------------
# TRANSFORM: staging -> DW (dims + fact_order_line with USD conversion)
# ---------------------------------------------------------------------
def transform_staging_to_dw():
    logging.info("==> Transforming staging -> DW (dims + fact_order_line)")

    with _connect(DB_DWH) as conn:
        with conn.cursor() as cur:
            # DIM CUSTOMER (upsert by natural key)
            cur.execute("""
                INSERT INTO dw.dim_customer (customer_id, first_name, last_name, email, country)
                SELECT s.customer_id, s.first_name, s.last_name, s.email, s.country
                FROM staging.customers s
                ON CONFLICT (customer_id) DO NOTHING;
            """)

            # DIM PRODUCT
            cur.execute("""
                INSERT INTO dw.dim_product (product_id, product_name, category, subcategory, brand)
                SELECT s.product_id, s.product_name, s.category, s.subcategory, s.brand
                FROM staging.product_descriptions s
                ON CONFLICT (product_id) DO NOTHING;
            """)

            # DIM DATE
            cur.execute("""
                INSERT INTO dw.dim_date (full_date, year, month, day, dow)
                SELECT DISTINCT
                    DATE(o.order_date) AS full_date,
                    EXTRACT(YEAR  FROM o.order_date)::INT AS year,
                    EXTRACT(MONTH FROM o.order_date)::INT AS month,
                    EXTRACT(DAY   FROM o.order_date)::INT AS day,
                    EXTRACT(DOW   FROM o.order_date)::INT AS dow
                FROM staging.orders o
                ON CONFLICT (full_date) DO NOTHING;
            """)

            # Ensure dim_time was seeded by init SQL (0..23). If not, seed it here safely.
            cur.execute("""
                INSERT INTO dw.dim_time (hour_of_day)
                SELECT g
                FROM generate_series(0,23) AS g
                WHERE NOT EXISTS (SELECT 1 FROM dw.dim_time)
                ON CONFLICT DO NOTHING;
            """)

            # FACT ORDER LINE (truncate & reload for MVP)
            cur.execute("TRUNCATE TABLE dw.fact_order_line RESTART IDENTITY;")
            # Conversion: join order date & currency → currency_rates; if missing, default rate=1.0
            cur.execute("""
                INSERT INTO dw.fact_order_line (
                    order_id, order_item_id, customer_key, product_key, date_key, time_key,
                    quantity, unit_price_usd, total_price_usd, created_at
                )
                SELECT
                    i.order_id,
                    i.order_item_id,
                    dc.customer_key,
                    dp.product_key,
                    dd.date_key,
                    dt.time_key,
                    i.quantity,
                    ROUND(i.unit_price * COALESCE(cr.rate, 1.0), 2) AS unit_price_usd,
                    ROUND(i.quantity * i.unit_price * COALESCE(cr.rate, 1.0), 2) AS total_price_usd,
                    NOW()
                FROM staging.order_items i
                JOIN staging.orders o
                  ON o.order_id = i.order_id
                JOIN dw.dim_customer dc
                  ON dc.customer_id = o.customer_id
                JOIN dw.dim_product dp
                  ON dp.product_id = i.product_id
                JOIN dw.dim_date dd
                  ON dd.full_date = DATE(o.order_date)
                JOIN dw.dim_time dt
                  ON dt.hour_of_day = EXTRACT(HOUR FROM o.order_date)::INT
                LEFT JOIN staging.currency_rates cr
                  ON cr.rate_date = DATE(o.order_date)
                 AND cr.currency_from = o.currency
                 AND cr.currency_to = 'USD';
            """)

        conn.commit()

    logging.info("==> Transform complete: dims and fact_order_line populated.")


# ---------------------------------------------------------------------
# AGGREGATE: Build dw.fact_order_hourly from dw.fact_order_line
# ---------------------------------------------------------------------
def aggregate_hourly_to_dw():
    logging.info("==> Aggregating hourly metrics into dw.fact_order_hourly")

    with _connect(DB_DWH) as conn:
        with conn.cursor() as cur:
            # Rebuild aggregation for the full dataset (MVP)
            cur.execute("DELETE FROM dw.fact_order_hourly;")
            cur.execute("""
                INSERT INTO dw.fact_order_hourly (date_key, time_key, total_orders, total_revenue_usd, items_sold)
                SELECT
                    fol.date_key,
                    fol.time_key,
                    COUNT(DISTINCT fol.order_id)        AS total_orders,
                    ROUND(SUM(fol.total_price_usd), 2)  AS total_revenue_usd,
                    SUM(fol.quantity)                   AS items_sold
                FROM dw.fact_order_line fol
                GROUP BY fol.date_key, fol.time_key
                ON CONFLICT (date_key, time_key) DO NOTHING;
            """)

        conn.commit()

    logging.info("==> Hourly aggregation complete.")


# ---------------------------------------------------------------------
# DAG tasks
# ---------------------------------------------------------------------
extract_db1 = PythonOperator(
    task_id="extract_db1_to_staging",
    python_callable=extract_db1_to_staging,
    dag=dag,
)

extract_db2 = PythonOperator(
    task_id="extract_db2_to_staging",
    python_callable=extract_db2_to_staging,
    dag=dag,
)

seed_rates = PythonOperator(
    task_id="seed_currency_rates_from_orders",
    python_callable=seed_currency_rates_from_orders,
    dag=dag,
)

transform_dw = PythonOperator(
    task_id="transform_staging_to_dw",
    python_callable=transform_staging_to_dw,
    dag=dag,
)

aggregate_hourly = PythonOperator(
    task_id="aggregate_hourly_to_dw",
    python_callable=aggregate_hourly_to_dw,
    dag=dag,
)

# Orchestration
[extract_db1, extract_db2] >> seed_rates >> transform_dw >> aggregate_hourly
