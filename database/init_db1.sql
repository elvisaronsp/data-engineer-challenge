
--Database 1

DROP TABLE IF EXISTS order_items, orders, customers CASCADE;
CREATE TABLE IF NOT EXISTS customers (
    customer_id BIGINT PRIMARY KEY,
    first_name  VARCHAR(100),
    last_name   VARCHAR(100),
    email       VARCHAR(150),
    country     VARCHAR(100)
);

INSERT INTO customers VALUES
(1, 'Alice','Silva','alice@example.com','Brazil'),
(2, 'Bruno','Souza','bruno@example.com','Brazil'),
(3, 'Carol','Meyer','carol@example.com','USA'),
(4, 'Daniel','Lopes','daniel@example.com','Portugal'),
(5, 'Evelyn','Costa','evelyn@example.com','Brazil'),
(6, 'Felipe','Ramos','felipe@example.com','USA'),
(7, 'Gabriela','Torres','gabriela@example.com','Spain'),
(8, 'Henrique','Oliveira','henrique@example.com','Brazil'),
(9, 'Isabella','Moura','isabella@example.com','France'),
(10,'Javier','Martinez','javier@example.com','Mexico');

CREATE TABLE IF NOT EXISTS orders (
    order_id     BIGINT PRIMARY KEY,
    customer_id  BIGINT NOT NULL,
    order_date   TIMESTAMPTZ NOT NULL,
    order_status VARCHAR(20) DEFAULT 'completed',
    currency     VARCHAR(10) DEFAULT 'USD'
);

INSERT INTO orders VALUES
(1001, 1, NOW() - INTERVAL '10 days', 'Completed', 'BRL'),
(1002, 2, NOW() - INTERVAL '9 days',  'Completed', 'USD'),
(1003, 3, NOW() - INTERVAL '8 days',  'Completed', 'EUR'),
(1004, 4, NOW() - INTERVAL '7 days',  'Pending',   'USD'),
(1005, 5, NOW() - INTERVAL '6 days',  'Completed', 'BRL'),
(1006, 6, NOW() - INTERVAL '5 days',  'Cancelled', 'EUR'),
(1007, 7, NOW() - INTERVAL '4 days',  'Completed', 'USD'),
(1008, 8, NOW() - INTERVAL '3 days',  'Completed', 'EUR'),
(1009, 9, NOW() - INTERVAL '2 days',  'Pending',   'BRL'),
(1010,10, NOW() - INTERVAL '1 day',   'Completed', 'USD');

CREATE TABLE IF NOT EXISTS order_items (
    order_item_id BIGINT PRIMARY KEY,
    order_id      BIGINT NOT NULL,
    product_id    BIGINT NOT NULL,
    quantity      INT NOT NULL,
    unit_price    NUMERIC(18,2) NOT NULL
);

INSERT INTO order_items VALUES
(20001, 1001, 501, 1, 150.00),
(20002, 1001, 502, 2, 300.00),
(20003, 1002, 503, 1, 1200.00),
(20004, 1003, 504, 1, 2500.00),
(20005, 1004, 505, 3,  800.00),
(20006, 1005, 510, 2,  220.00),
(20007, 1006, 512, 1,  100.00),
(20008, 1007, 515, 1,  550.00),
(20009, 1008, 518, 2,  199.00),
(20010, 1009, 520, 1,  750.00);
