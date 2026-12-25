
-- Create retail analytics database
CREATE DATABASE IF NOT EXISTS retail_analytics;

-- Curated transaction table
CREATE EXTERNAL TABLE IF NOT EXISTS
retail_analytics.transactions (
    transaction_id STRING,
    customer_id STRING,
    product_id STRING,
    product_category STRING,
    store_id STRING,
    quantity INT,
    unit_price DOUBLE,
    payment_method STRING,
    transaction_status STRING,
    transaction_timestamp TIMESTAMP,
    total_amount DOUBLE
)
PARTITIONED BY (
    year INT,
    month INT,
    day INT
)
STORED AS PARQUET
LOCATION 's3://YOUR_BUCKET/curated/transactions/'
TBLPROPERTIES (
    'parquet.compression' = 'SNAPPY'
);

-- Aggregated daily sales table
CREATE EXTERNAL TABLE IF NOT EXISTS
retail_analytics.daily_sales (
    store_id STRING,
    product_category STRING,
    total_revenue DOUBLE,
    units_sold BIGINT,
    total_transactions BIGINT,
    unique_customers BIGINT,
    average_transaction_value DOUBLE,
    day INT
)
PARTITIONED BY (
    year INT,
    month INT
)
STORED AS PARQUET
LOCATION 's3://YOUR_BUCKET/aggregated/daily_sales/'
TBLPROPERTIES (
    'parquet.compression' = 'SNAPPY'
);

-- Discover curated partitions
MSCK REPAIR TABLE retail_analytics.transactions;

-- Discover aggregated partitions
MSCK REPAIR TABLE retail_analytics.daily_sales;
