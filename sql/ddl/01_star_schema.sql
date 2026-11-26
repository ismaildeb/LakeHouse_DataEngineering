CREATE TABLE IF NOT EXISTS dim_customer (
    customer_key TEXT PRIMARY KEY,
    customer_unique_id TEXT,
    zip_code_prefix TEXT,
    city TEXT,
    state TEXT
);
CREATE TABLE IF NOT EXISTS dim_product (
    product_key TEXT PRIMARY KEY,
    category_name TEXT,
    category_name_english TEXT,
    name_length INTEGER,
    description_length INTEGER,
    photos_qty INTEGER,
    weight_g DOUBLE PRECISION,
    length_cm DOUBLE PRECISION,
    height_cm DOUBLE PRECISION,
    width_cm DOUBLE PRECISION
);
CREATE TABLE IF NOT EXISTS dim_seller (
    seller_key TEXT PRIMARY KEY,
    zip_code_prefix TEXT,
    city TEXT,
    state TEXT
);

CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER PRIMARY KEY,
    full_date DATE NOT NULL,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    day INTEGER NOT NULL,
    month_name TEXT,
    weekday_name TEXT,
    is_weekend BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_order_items (
    order_id TEXT NOT NULL,
    order_item_id INTEGER NOT NULL,
    customer_key TEXT,
    product_key TEXT,
    seller_key TEXT,
    purchase_date_key INTEGER,
    delivered_date_key INTEGER,
    estimated_delivery_date_key INTEGER,
    order_status TEXT,
    price DOUBLE PRECISION,
    freight_value DOUBLE PRECISION,
    is_late BOOLEAN,
    review_score INTEGER,
    PRIMARY KEY (order_id, order_item_id),
    FOREIGN KEY (customer_key) REFERENCES dim_customer(customer_key),
    FOREIGN KEY (product_key) REFERENCES dim_product(product_key),
    FOREIGN KEY (seller_key) REFERENCES dim_seller(seller_key),
    FOREIGN KEY (purchase_date_key) REFERENCES dim_date(date_key),
    FOREIGN KEY (delivered_date_key) REFERENCES dim_date(date_key),
    FOREIGN KEY (estimated_delivery_date_key) REFERENCES dim_date(date_key)
);
