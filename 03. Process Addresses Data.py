# Databricks notebook source
# MAGIC %md
# MAGIC ## Process Addresses Data
# MAGIC 1. Ingest the data into the data lakehouse - bronze_addresses
# MAGIC 2. Perform data quality checks and transform the data as required - silver_addresses_clean
# MAGIC 3. Apply changes to the Addresses data (SCD Type 2) - silver_addresses

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Ingest the data into the data lakehouse - bronze_addresses

# COMMAND ----------

# MAGIC %md
# MAGIC ![](/Workspace/dea-course/dea-delta-live-tables/images/Screenshot 2025-08-07 at 7.21.13 PM.png)

# COMMAND ----------

import dlt
import pyspark.sql.functions as F 

# COMMAND ----------



@dlt.table(
    name="bronze_addresses",
    table_properties={'quality':'bronze'},
    comment='Raw addresses data ingested from the source system'
)
def create_bronze_addresses():
    return spark.readStream.format('cloudFiles') \
            .option('cloudFiles.format','csv') \
            .option('cloudFiles.inferColumnTypes', 'true') \
            .load('/Volumes/circuitbox/landing/operational_data/addresses/') \
            .select(
                "*",
                F.col("_metadata.file_path").alias("input_file_path"),
                F.current_timestamp().alias("ingest_timestamp")
            )



# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### 2. Perform data quality checks and transform the data as required - silver_addresses_clean

# COMMAND ----------

# MAGIC %md
# MAGIC ![](/Workspace/dea-course/dea-delta-live-tables/images/Screenshot 2025-08-07 at 7.33.28 PM.png)

# COMMAND ----------

@dlt.table(
  name='silver_addresses_clean',
  table_properties={'quality':'silver'},
  comment='Cleaned addresses data'
)
@dlt.expect("valid_postcode", "LENGTH(postcode) = 5")
@dlt.expect_or_drop("valid_address_line_1", "address_line_1 IS NOT NULL")
@dlt.expect_or_fail("valid_customer_id", "customer_id IS NOT NULL")
def create_silver_addresses_clean():
  return (
    spark.readStream.table("LIVE.bronze_addresses")
      .select(
        "customer_id",
        "address_line_1",
        "city",
        "state",
        "postcode",
        F.col("created_date").cast("date")
      )
  )

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Apply changes to the Addresses data (SCD Type 2) - silver_addresses

# COMMAND ----------

# MAGIC %md
# MAGIC ![](/Workspace/dea-course/dea-delta-live-tables/images/Screenshot 2025-08-08 at 8.25.28 AM.png)

# COMMAND ----------

dlt.create_streaming_table(
    name='silver_addresses',
    table_properties={'quality':'silver'},
    comment='Cleaned addresses data'
)

dlt.apply_changes(
    target="silver_addresses",
    source="silver_addresses_clean",
    keys=["customer_id"],
    sequence_by="created_date",
    stored_as_scd_type=2
)    