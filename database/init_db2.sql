--Database 2
DROP TABLE IF EXISTS product_descriptions CASCADE;

CREATE TABLE IF NOT EXISTS product_descriptions (
    product_id   BIGINT PRIMARY KEY,
    product_name VARCHAR(255),
    category     VARCHAR(100),
    subcategory  VARCHAR(100),
    brand        VARCHAR(100)
);

INSERT INTO product_descriptions VALUES
(501, 'Gaming Mouse',          'Electronics', 'Accessories', 'Logitech'),
(502, 'Mechanical Keyboard',   'Electronics', 'Accessories', 'Razer'),
(503, 'HD Monitor 27"',        'Electronics', 'Display',     'Samsung'),
(504, '4K TV 55"',             'Electronics', 'Display',     'Sony'),
(505, 'Wireless Headset',      'Audio',       'Headphones',  'HyperX'),
(506, 'Bluetooth Speaker',     'Audio',       'Speakers',    'JBL'),
(507, 'Smartphone 128GB',      'Mobiles',     'Phones',      'Apple'),
(508, 'Tablet 10"',            'Mobiles',     'Tablets',     'Samsung'),
(509, 'Laptop 14"',            'Computers',   'Notebooks',   'Dell'),
(510, 'External SSD 1TB',      'Storage',     'Drives',      'Sandisk'),
(511, 'USB Flash 64GB',        'Storage',     'Drives',      'Kingston'),
(512, 'Power Bank 20000mAh',   'Accessories', 'Power',       'Anker'),
(513, 'Smartwatch',            'Wearables',   'Watches',     'Garmin'),
(514, 'Fitness Band',          'Wearables',   'Watches',     'Xiaomi'),
(515, 'Router Wi-Fi 6',        'Networking',  'Routers',     'TP-Link'),
(516, 'Webcam HD',             'Electronics', 'Cameras',     'Logitech'),
(517, 'Printer Laser',         'Office',      'Printers',    'HP'),
(518, 'Ergonomic Chair',       'Furniture',   'Office',      'Secretlab'),
(519, 'Desk Lamp LED',         'Furniture',   'Lighting',    'Philips'),
(520, 'Office Desk',           'Furniture',   'Office',      'IKEA');
