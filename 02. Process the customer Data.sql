-- Databricks notebook source
-- MAGIC %md
-- MAGIC ## Process the Customer Data
-- MAGIC 1. Ingest the data into the data lakehouse
-- MAGIC 2. Perform data quality checks and transform the data as required - silver_customers_clean
-- MAGIC 3. Apply changes to the Customers data - silver_customers

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 1. Ingest the data into the data lakehouse - bronze_customers

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE bronze_customers
COMMENT 'Raw customer data ingested from the source system operational data'
TBLPROPERTIES ('quality' = 'bronze')
AS 
SELECT 
  *,
  _metadata.file_path AS input_file_path,
  CURRENT_TIMESTAMP() AS ingestion_timestamp
FROM cloud_files(
  '/Volumes/circuitbox/landing/operational_data/customers/',
  'json',
  map(
    'cloudFiles.inferColumnTypes', 'true',
    'cloudFiles.schemaHints', 'customer_id BIGINT, date_of_birth DATE'
  )
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 2. Perform data quality checks and transform the data as required - silver_customers_clean

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ![](/Workspace/dea-course/dea-delta-live-tables/images/Screenshot 2025-08-07 at 5.44.09 PM.png)

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE silver_customers_clean(
  CONSTRAINT valid_customer_id EXPECT (customer_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT valid_customer_name EXPECT (customer_name IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_telephone EXPECT (LENGTH(telephone)>=10),
  CONSTRAINT valid_email EXPECT (email IS NOT NULL),
  CONSTRAINT valid_date_of_birth EXPECT(date_of_birth >= '1920-01-01')
)
COMMENT 'Clean Customer data after applying transformations'
TBLPROPERTIES ('quality' = 'silver')
AS
SELECT
  customer_id,
  customer_name,
  CAST(date_of_birth AS DATE),
  telephone,
  email,
  CAST(created_date AS DATE)
FROM
  STREAM(LIVE.bronze_customers)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 3. Apply changes to the Customers data - silver_customers

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ![](/Workspace/dea-course/dea-delta-live-tables/images/Screenshot 2025-08-07 at 6.17.31 PM.png)

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE silver_customers
COMMENT 'SCD type 1 customers data'
TBLPROPERTIES ('quality' = 'silver')


-- COMMAND ----------

APPLY CHANGES INTO silver_customers
FROM STREAM(LIVE.silver_customers_clean)
KEYS(customer_id)
SEQUENCE BY created_date
STORED AS SCD TYPE 1; -- Optional. Type 1 is default