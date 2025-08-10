-- Databricks notebook source
-- MAGIC %md
-- MAGIC ## Process the Customer Data
-- MAGIC 1. Ingest the data into the data lakehouse
-- MAGIC 2. Perform data quality checks and transform the data as required - silver_orders_clean
-- MAGIC 3. EXPLODE the items array from the order object - silver_orders

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ![](/Workspace/dea-course/dea-delta-live-tables/images/Screenshot 2025-08-10 at 8.54.38 AM.png)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 1. Ingest the data into the data lakehouse
-- MAGIC

-- COMMAND ----------

CREATE OR REFRESH  STREAMING TABLE bronze_orders
COMMENT 'raw orders data'
TBLPROPERTIES('quality'='bronze')
AS
SELECT 
  *,
   _metadata.file_path as input_file_path,
  CURRENT_TIMESTAMP() AS ingestion_timestamp 
FROM 
  cloud_files(
    '/Volumes/circuitbox/landing/operational_data/orders/',
    'json',
    map(
      'cloudFiles.inferColumnTypes', 'true',
      'cloudFiles.schemaHints', 'order_timestamp TIMESTAMP'
    )
)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 2. Perform data quality checks and transform the data as required - silver_orders_clean

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE silver_orders_clean(
  CONSTRAINT valid_customer_id EXPECT (customer_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT valid_order_id EXPECT (order_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT valid_order_status EXPECT(order_status IN ('Pending', 'Shipped', 'Cancelled', 'Completed')),
  CONSTRAINT valid_payment_method EXPECT(payment_method IN ('Credit Card', 'Bank Transfer', 'PayPal'))
)
COMMENT 'cleaned orders data'
TBLPROPERTIES('quality'='bronze')
AS
SELECT
  order_id,
  customer_id,
  CAST(order_timestamp AS TIMESTAMP),
  payment_method,
  order_status,
  items
FROM
  STREAM(LIVE.bronze_orders)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 3. EXPLODE the items array from the order object - silver_orders

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE silver_orders
COMMENT 'orders data enriched'
TBLPROPERTIES('quality'='silver')
SELECT
  order_id,
  customer_id,
  order_timestamp,
  payment_method,
  order_status,
  item.item_id,
  item.name AS item_name,
  item.price AS item_price,
  item.quantity AS item_quantity,
  item.category AS item_category
FROM (
  SELECT
   order_id,
   customer_id,
   order_timestamp,
   payment_method,
   order_status,
   EXPLODE(items) AS item
  FROM STREAM(LIVE.silver_orders_clean)
)