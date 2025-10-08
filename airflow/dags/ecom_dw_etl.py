from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
import psycopg2
import logging
from datetime import datetime


default_args = {
    "owner": "elvis.aron",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
}


DB_SRC1 = dict(host="ecommerce_db1", dbname="postgres", user="postgres", password="postgres")
DB_SRC2 = dict(host="ecommerce_db2", dbname="postgres", user="postgres", password="postgres")
DB_DWH  = dict(host="data_warehouse", dbname="postgres", user="postgres", password="postgres")


def extract_db1_to_staging():
    """Extrai customers, orders e order_items do DB1 e carrega para staging."""
    logging.info("Iniciando extração do ecommerce_db1...")

    conn_src = psycopg2.connect(**DB_SRC1)
    conn_dw = psycopg2.connect(**DB_DWH)
    csrc = conn_src.cursor()
    cdst = conn_dw.cursor()

    cdst.execute("TRUNCATE TABLE staging.customers RESTART IDENTITY CASCADE;")
    cdst.execute("TRUNCATE TABLE staging.orders RESTART IDENTITY CASCADE;")
    cdst.execute("TRUNCATE TABLE staging.order_items RESTART IDENTITY CASCADE;")

    csrc.execute("SELECT customer_id, first_name, last_name, email, country FROM customers;")
    rows = csrc.fetchall()
    for r in rows:
        cdst.execute("""
            INSERT INTO staging.customers (customer_id, first_name, last_name, email, country)
            VALUES (%s, %s, %s, %s, %s);
        """, r)
    logging.info(f"{len(rows)} registros de customers carregados.")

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
    logging.info(f"{len(rows)} registros de orders carregados.")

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
    logging.info(f"{len(rows)} registros de order_items carregados.")

    conn_dw.commit()
    csrc.close(); cdst.close()
    conn_src.close(); conn_dw.close()
    logging.info("Extração do DB1 finalizada com sucesso.")


def extract_db2_to_staging():
    """Extrai descrições de produtos do DB2 e carrega em staging.product_descriptions."""
    logging.info("Iniciando extração do ecommerce_db2...")

    conn_src = psycopg2.connect(**DB_SRC2)
    conn_dw = psycopg2.connect(**DB_DWH)
    csrc = conn_src.cursor()
    cdst = conn_dw.cursor()

    cdst.execute("TRUNCATE TABLE staging.product_descriptions RESTART IDENTITY CASCADE;")
    csrc.execute("""
        SELECT product_id, product_name, category, subcategory, brand
        FROM product_descriptions;
    """)
    rows = csrc.fetchall()
    for r in rows:
        cdst.execute("""
            INSERT INTO staging.product_descriptions (product_id, product_name, category, subcategory, brand)
            VALUES (%s, %s, %s, %s, %s);
        """, r)

    conn_dw.commit()
    csrc.close(); cdst.close()
    conn_src.close(); conn_dw.close()
    logging.info(f"{len(rows)} registros de produtos carregados para staging.product_descriptions.")


def transform_staging_to_dw():
    """Transforma dados da staging e carrega no Data Warehouse."""
    logging.info("Iniciando transformação e carga no DW...")

    conn_dw = psycopg2.connect(**DB_DWH)
    cur = conn_dw.cursor()

    cur.execute("""
        INSERT INTO dw.dim_customer (customer_id, first_name, last_name, email, country)
        SELECT s.customer_id, s.first_name, s.last_name, s.email, s.country
        FROM staging.customers s
        ON CONFLICT (customer_id) DO NOTHING;
    """)

    cur.execute("""
        INSERT INTO dw.dim_product (product_id, product_name, category, subcategory, brand)
        SELECT s.product_id, s.product_name, s.category, s.subcategory, s.brand
        FROM staging.product_descriptions s
        ON CONFLICT (product_id) DO NOTHING;
    """)

    cur.execute("""
        INSERT INTO dw.dim_date (full_date, year, month, day, dow)
        SELECT DISTINCT
            DATE(order_date),
            EXTRACT(YEAR FROM order_date)::INT,
            EXTRACT(MONTH FROM order_date)::INT,
            EXTRACT(DAY FROM order_date)::INT,
            EXTRACT(DOW FROM order_date)::INT
        FROM staging.orders s
        ON CONFLICT (full_date) DO NOTHING;
    """)

    cur.execute("TRUNCATE TABLE dw.fact_order_line RESTART IDENTITY;")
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
            i.unit_price,
            (i.quantity * i.unit_price) AS total_price_usd,
            NOW()
        FROM staging.order_items i
        JOIN staging.orders o ON o.order_id = i.order_id
        JOIN dw.dim_customer dc ON dc.customer_id = o.customer_id
        JOIN dw.dim_product dp ON dp.product_id = i.product_id
        JOIN dw.dim_date dd ON dd.full_date = DATE(o.order_date)
        JOIN dw.dim_time dt ON dt.hour_of_day = EXTRACT(HOUR FROM o.order_date)::INT;
    """)

    conn_dw.commit()
    cur.close(); conn_dw.close()
    logging.info("Transformação concluída e fatos carregados com sucesso.")


with DAG(
    dag_id="ecom_dw_etl",
    default_args=default_args,
    description="ETL para pipeline eCommerce → Data Warehouse",
    schedule_interval="@daily",
    start_date=days_ago(1),
    catchup=False,
    tags=["etl", "postgres", "ecommerce"],
) as dag:

    extract_db1 = PythonOperator(
        task_id="extract_db1_to_staging",
        python_callable=extract_db1_to_staging
    )

    extract_db2 = PythonOperator(
        task_id="extract_db2_to_staging",
        python_callable=extract_db2_to_staging
    )

    transform_dw = PythonOperator(
        task_id="transform_staging_to_dw",
        python_callable=transform_staging_to_dw
    )

    [extract_db1, extract_db2] >> transform_dw
