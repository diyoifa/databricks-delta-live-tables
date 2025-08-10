-- Databricks notebook source
-- MAGIC %md
-- MAGIC ## Set-up the project environment for circuitbox Data Lakehouse
-- MAGIC 1. Create external location - dea_course_ext_dl_circuitbox
-- MAGIC 2. Create Catalog - circuitbox
-- MAGIC 3. Create Schemas
-- MAGIC - landing
-- MAGIC - lakehouse
-- MAGIC 4. Create Volumen - operational_data

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ![](./Screenshot 2025-08-07 at 4.21.11 PM.png)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 1. Create external location - dea_course_ext_dl_circuitbox

-- COMMAND ----------

CREATE EXTERNAL LOCATION IF NOT EXISTS dea_course_ext_dl_circuitbox
URL "abfss://circuitbox@deacoursegreg.dfs.core.windows.net/"
WITH (CREDENTIAL dea_course_ws_ext)
COMMENT 'External location for circuitbox'


-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 2. Create Catalog - circuitbox

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS circuitbox
MANAGED LOCATION 'abfss://circuitbox@deacoursegreg.dfs.core.windows.net/'
COMMENT 'Catalog for circuitbox'


-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Create Schemas

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS circuitbox.landing
  MANAGED LOCATION 'abfss://circuitbox@deacoursegreg.dfs.core.windows.net/landing';

CREATE SCHEMA IF NOT EXISTS circuitbox.lakehouse
  MANAGED LOCATION 'abfss://circuitbox@deacoursegreg.dfs.core.windows.net/lakehouse';


-- COMMAND ----------

DESCRIBE SCHEMA circuitbox.landing

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 4. Create Volume

-- COMMAND ----------

CREATE  EXTERNAL VOLUME IF NOT EXISTS circuitbox.landing.operational_data
 LOCATION 'abfss://circuitbox@deacoursegreg.dfs.core.windows.net/landing/operational_data'
 COMMENT 'Operational data volume'



-- COMMAND ----------

-- MAGIC %fs ls '/Volumes/circuitbox/landing/operational_data/'

-- COMMAND ----------

