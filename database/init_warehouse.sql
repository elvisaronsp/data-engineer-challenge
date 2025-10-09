-- Data Warehouse Initialization Script
-- Author: Elvis Aron
-- Description: Creates staging and DW schemas with full star-model design

-- SCHEMAS
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dw;

-- STAGING TABLES
CREATE TABLE IF NOT EXISTS staging.customers (
    customer_id      BIGINT PRIMARY KEY,
    first_name       VARCHAR(100),
    last_name        VARCHAR(100),
    email            VARCHAR(150),
    country          VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS staging.orders (
    order_id         BIGINT PRIMARY KEY,
    customer_id      BIGINT NOT NULL,
    order_date       TIMESTAMPTZ NOT NULL,
    order_status     VARCHAR(50),
    currency         VARCHAR(10) DEFAULT 'USD'
);

CREATE TABLE IF NOT EXISTS staging.order_items (
    order_item_id    BIGINT PRIMARY KEY,
    order_id         BIGINT NOT NULL,
    product_id       BIGINT NOT NULL,
    quantity         INT NOT NULL,
    unit_price       NUMERIC(18,2) NOT NULL
);

CREATE TABLE IF NOT EXISTS staging.product_descriptions (
    product_id       BIGINT PRIMARY KEY,
    product_name     VARCHAR(255),
    category         VARCHAR(100),
    subcategory      VARCHAR(100),
    brand            VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS staging.currency_rates (
    rate_date        DATE NOT NULL,
    currency_from    VARCHAR(10) NOT NULL,
    currency_to      VARCHAR(10) NOT NULL,
    rate             NUMERIC(18,8) NOT NULL,
    CONSTRAINT currency_rates_uk UNIQUE(rate_date, currency_from, currency_to)
);

-- Helpful indexes for performance
CREATE INDEX IF NOT EXISTS idx_stg_orders_customer ON staging.orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_stg_items_order ON staging.order_items(order_id);
CREATE INDEX IF NOT EXISTS idx_stg_items_product ON staging.order_items(product_id);

-- DIMENSION TABLES
CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_key     BIGSERIAL PRIMARY KEY,
    customer_id      BIGINT UNIQUE NOT NULL,
    first_name       VARCHAR(100),
    last_name        VARCHAR(100),
    email            VARCHAR(150),
    country          VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_key      BIGSERIAL PRIMARY KEY,
    product_id       BIGINT UNIQUE NOT NULL,
    product_name     VARCHAR(255),
    category         VARCHAR(100),
    subcategory      VARCHAR(100),
    brand            VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key         BIGSERIAL PRIMARY KEY,
    full_date        DATE UNIQUE NOT NULL,
    year             INT,
    month            INT,
    day              INT,
    dow              INT
);

CREATE TABLE IF NOT EXISTS dw.dim_time (
    time_key         BIGSERIAL PRIMARY KEY,
    hour_of_day      INT UNIQUE NOT NULL
);

-- Seed dim_time with hours 0–23 if empty
INSERT INTO dw.dim_time (hour_of_day)
SELECT g
FROM generate_series(0,23) AS g
WHERE NOT EXISTS (SELECT 1 FROM dw.dim_time)
ON CONFLICT DO NOTHING;

-- FACT TABLES
CREATE TABLE IF NOT EXISTS dw.fact_order_line (
    order_line_key   BIGSERIAL PRIMARY KEY,
    order_id         BIGINT NOT NULL,
    order_item_id    BIGINT NOT NULL,
    customer_key     BIGINT NOT NULL,
    product_key      BIGINT NOT NULL,
    date_key         BIGINT NOT NULL,
    time_key         BIGINT NOT NULL,
    quantity         INT NOT NULL,
    unit_price_usd   NUMERIC(18,2) NOT NULL,
    total_price_usd  NUMERIC(18,2) NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL,
    CONSTRAINT fk_fol_customer FOREIGN KEY (customer_key) REFERENCES dw.dim_customer(customer_key),
    CONSTRAINT fk_fol_product  FOREIGN KEY (product_key)  REFERENCES dw.dim_product(product_key),
    CONSTRAINT fk_fol_date     FOREIGN KEY (date_key)     REFERENCES dw.dim_date(date_key),
    CONSTRAINT fk_fol_time     FOREIGN KEY (time_key)     REFERENCES dw.dim_time(time_key)
);

CREATE INDEX IF NOT EXISTS idx_fol_order   ON dw.fact_order_line(order_id);
CREATE INDEX IF NOT EXISTS idx_fol_date    ON dw.fact_order_line(date_key);
CREATE INDEX IF NOT EXISTS idx_fol_time    ON dw.fact_order_line(time_key);
CREATE INDEX IF NOT EXISTS idx_fol_product ON dw.fact_order_line(product_key);

CREATE TABLE IF NOT EXISTS dw.fact_order_hourly (
    date_key          BIGINT NOT NULL,
    time_key          BIGINT NOT NULL,
    total_orders      INT NOT NULL,
    total_revenue_usd NUMERIC(18,2) NOT NULL,
    items_sold        INT NOT NULL,
    CONSTRAINT pk_foh PRIMARY KEY (date_key, time_key),
    CONSTRAINT fk_foh_date FOREIGN KEY (date_key) REFERENCES dw.dim_date(date_key),
    CONSTRAINT fk_foh_time FOREIGN KEY (time_key) REFERENCES dw.dim_time(time_key)
);
-- END OF SCRIPT
